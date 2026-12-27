'use strict';

// A session kept in Redis.
//
// The storage contract is synchronous and Redis is not, so the whole session is
// read into memory when the backend is opened, every read is answered from
// there, and writes go to memory at once and to Redis in pipelined batches a
// moment later. `flush()` waits for everything written so far to land; call it
// before the process exits.
//
// The Redis client is the caller's (ioredis, or anything with the same
// `scan`, `mget`, `hgetall` and `pipeline` methods). whalibmob does not depend on
// one.
//
// Layout, under `prefix` (for example `wam:<instance>:`):
//   <prefix><key>      one string per named key ('auth', 'signal', …)
//   <prefix>pre-key    one hash for every one-time pre-key, field = id

const { Boom } = require('@hapi/boom');
const { isValidKey, preKeyId } = require('./Backend');

const PRE_KEY_HASH = 'pre-key';
const DEFAULT_FLUSH_MS = 250;

class RedisBackend {
  /**
   * Use `RedisBackend.open()`, which loads what Redis already holds.
   *
   * @param {object} opts
   * @param {object} opts.redis      an ioredis-compatible client
   * @param {string} opts.prefix     every key this session uses starts with it
   * @param {number} [opts.flushMs]  how long writes are gathered before they go out
   * @param {(err: Error) => void} [opts.onError]  told when a batch fails to land
   */
  constructor(opts) {
    if (!opts || !opts.redis) throw new TypeError('RedisBackend: redis is required');
    if (!opts.prefix)         throw new TypeError('RedisBackend: prefix is required');
    this.redis    = opts.redis;
    this.prefix   = String(opts.prefix);
    this.flushMs  = Number(opts.flushMs) >= 0 ? Number(opts.flushMs) : DEFAULT_FLUSH_MS;
    this.onError  = typeof opts.onError === 'function' ? opts.onError : null;

    this._data    = new Map();    // backend key → string
    this._dirty   = new Set();    // keys written or removed since the last batch
    this._timer   = null;
    this._inFlight = null;        // promise of the batch going out now
    this._closed  = false;
  }

  /** Open a backend and load every key it already holds. */
  static async open(opts) {
    const backend = new RedisBackend(opts);
    await backend.load();
    return backend;
  }

  async load() {
    this._data.clear();
    const named = [];
    let cursor = '0';
    do {
      const [next, found] = await this.redis.scan(cursor, 'MATCH', this.prefix + '*', 'COUNT', 500);
      cursor = String(next);
      for (const full of found) {
        const key = full.slice(this.prefix.length);
        if (key === PRE_KEY_HASH) continue;
        if (isValidKey(key) && preKeyId(key) === null) named.push(key);
      }
    } while (cursor !== '0');

    for (let i = 0; i < named.length; i += 200) {
      const chunk  = named.slice(i, i + 200);
      const values = await this.redis.mget(...chunk.map(k => this.prefix + k));
      chunk.forEach((key, n) => {
        if (values[n] !== null && values[n] !== undefined) this._data.set(key, String(values[n]));
      });
    }

    const preKeys = await this.redis.hgetall(this.prefix + PRE_KEY_HASH);
    for (const [id, value] of Object.entries(preKeys || {})) {
      if (/^\d+$/.test(id)) this._data.set('pre-key/' + Number(id), String(value));
    }
    return this._data.size;
  }

  read(key) {
    this._assertKey(key);
    const v = this._data.get(key);
    return v === undefined ? null : v;
  }

  write(key, value) {
    this._assertKey(key);
    if (typeof value !== 'string') {
      throw new TypeError('RedisBackend: value must be a string, got ' + typeof value);
    }
    if (this._data.get(key) === value) return;
    this._data.set(key, value);
    this._mark(key);
  }

  remove(key) {
    this._assertKey(key);
    if (!this._data.has(key)) return;
    this._data.delete(key);
    this._mark(key);
  }

  list(prefix) {
    const want = prefix == null ? '' : String(prefix);
    return [...this._data.keys()].filter(k => k.startsWith(want)).sort();
  }

  /** How many keys are held. */
  get size() {
    return this._data.size;
  }

  /** Whether writes are still waiting to reach Redis. */
  get pending() {
    return this._dirty.size > 0 || !!this._inFlight;
  }

  /** Wait until everything written so far is in Redis. */
  async flush() {
    if (this._timer) { clearTimeout(this._timer); this._timer = null; }
    while (this._inFlight || this._dirty.size) {
      if (this._inFlight) { await this._inFlight.catch(() => {}); continue; }
      await this._send();
    }
  }

  /** Flush, then stop writing. Reads keep working from memory. */
  async close() {
    await this.flush();
    this._closed = true;
  }

  /** Delete every key of this session from Redis and from memory. */
  async destroy() {
    if (this._timer) { clearTimeout(this._timer); this._timer = null; }
    if (this._inFlight) await this._inFlight.catch(() => {});
    this._dirty.clear();
    this._data.clear();
    let cursor = '0';
    do {
      const [next, found] = await this.redis.scan(cursor, 'MATCH', this.prefix + '*', 'COUNT', 500);
      cursor = String(next);
      if (found.length) await this.redis.del(...found);
    } while (cursor !== '0');
  }

  _mark(key) {
    if (this._closed) return;
    this._dirty.add(key);
    if (this._timer || this._inFlight) return;
    this._timer = setTimeout(() => {
      this._timer = null;
      this._send().catch(() => {});
    }, this.flushMs);
    if (this._timer.unref) this._timer.unref();
  }

  _send() {
    if (!this._dirty.size) return Promise.resolve();
    const keys = [...this._dirty];
    this._dirty.clear();

    const pipe = this.redis.pipeline();
    for (const key of keys) {
      const value = this._data.get(key);
      const id = preKeyId(key);
      if (id !== null) {
        if (value === undefined) pipe.hdel(this.prefix + PRE_KEY_HASH, String(id));
        else pipe.hset(this.prefix + PRE_KEY_HASH, String(id), value);
      } else if (value === undefined) {
        pipe.del(this.prefix + key);
      } else {
        pipe.set(this.prefix + key, value);
      }
    }

    this._inFlight = pipe.exec()
      .then((results) => {
        const failed = (results || []).find(r => r && r[0]);
        if (failed) throw failed[0];
      })
      .catch((err) => {
        // Put them back: the next batch tries again.
        for (const key of keys) this._dirty.add(key);
        if (this.onError) { try { this.onError(err); } catch (_) {} }
        throw err;
      })
      .finally(() => {
        this._inFlight = null;
        if (this._dirty.size && !this._timer && !this._closed) {
          this._timer = setTimeout(() => {
            this._timer = null;
            this._send().catch(() => {});
          }, Math.max(this.flushMs, 1000));
          if (this._timer.unref) this._timer.unref();
        }
      });
    return this._inFlight;
  }

  _assertKey(key) {
    if (!isValidKey(key)) {
      throw new Boom('RedisBackend: unknown key ' + JSON.stringify(key), { statusCode: 400 });
    }
  }
}

RedisBackend.PRE_KEY_HASH = PRE_KEY_HASH;

module.exports = { RedisBackend };
