'use strict';

const test   = require('node:test');
const assert = require('node:assert/strict');
const fs     = require('fs');
const os     = require('os');
const path   = require('path');

const { RedisBackend } = require('../lib/store/RedisBackend');
const { FileBackend }  = require('../lib/store/FileBackend');
const { MemoryBackend } = require('../lib/store/MemoryBackend');
const { copySession, compareSessions } = require('../lib/store/migrate');
const sessionFs = require('../lib/store/sessionFs');

// The ioredis methods RedisBackend calls, over two Maps.
class FakeRedis {
  constructor() {
    this.strings = new Map();
    this.hashes  = new Map();
    this.failNext = false;
  }

  _keys() {
    return [...this.strings.keys(), ...this.hashes.keys()];
  }

  async scan(_cursor, _match, pattern, _count, _n) {
    const prefix = pattern.replace(/\*$/, '');
    return ['0', this._keys().filter(k => k.startsWith(prefix))];
  }

  async mget(...keys) {
    return keys.map(k => (this.strings.has(k) ? this.strings.get(k) : null));
  }

  async hgetall(key) {
    return Object.fromEntries(this.hashes.get(key) || new Map());
  }

  async del(...keys) {
    let n = 0;
    for (const k of keys) n += (this.strings.delete(k) ? 1 : 0) + (this.hashes.delete(k) ? 1 : 0);
    return n;
  }

  pipeline() {
    const ops = [];
    const self = this;
    const pipe = {
      set(k, v)        { ops.push(() => self.strings.set(k, v)); return pipe; },
      del(k)           { ops.push(() => { self.strings.delete(k); self.hashes.delete(k); }); return pipe; },
      hset(k, f, v)    { ops.push(() => { if (!self.hashes.has(k)) self.hashes.set(k, new Map()); self.hashes.get(k).set(f, v); }); return pipe; },
      hdel(k, f)       { ops.push(() => { const h = self.hashes.get(k); if (h) { h.delete(f); if (!h.size) self.hashes.delete(k); } }); return pipe; },
      async exec() {
        if (self.failNext) { self.failNext = false; throw new Error('redis down'); }
        for (const op of ops) op();
        return ops.map(() => [null, 'OK']);
      }
    };
    return pipe;
  }
}

function tmpDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'wam-redis-'));
}

test('RedisBackend writes named keys as strings and pre-keys into one hash', async () => {
  const redis = new FakeRedis();
  const b = await RedisBackend.open({ redis, prefix: 'wam:k1:session:', flushMs: 5 });
  b.write('auth', '{"a":1}');
  b.write('pre-key/7', '{"id":7}');
  b.write('pre-key/8', '{"id":8}');
  await b.flush();

  assert.equal(redis.strings.get('wam:k1:session:auth'), '{"a":1}');
  const hash = redis.hashes.get('wam:k1:session:pre-key');
  assert.equal(hash.get('7'), '{"id":7}');
  assert.equal(hash.get('8'), '{"id":8}');
  assert.equal(b.pending, false);

  b.remove('pre-key/7');
  b.remove('auth');
  await b.flush();
  assert.equal(redis.strings.has('wam:k1:session:auth'), false);
  assert.equal(redis.hashes.get('wam:k1:session:pre-key').has('7'), false);
});

test('RedisBackend loads what Redis holds when it is opened again', async () => {
  const redis = new FakeRedis();
  const first = await RedisBackend.open({ redis, prefix: 'p:', flushMs: 5 });
  first.write('auth', 'A');
  first.write('signal', 'S');
  first.write('pre-key/3', 'P3');
  await first.close();

  const second = await RedisBackend.open({ redis, prefix: 'p:' });
  assert.equal(second.read('auth'), 'A');
  assert.equal(second.read('signal'), 'S');
  assert.equal(second.read('pre-key/3'), 'P3');
  assert.deepEqual(second.list('pre-key/'), ['pre-key/3']);
  assert.equal(second.read('history'), null);
});

test('RedisBackend leaves other prefixes alone', async () => {
  const redis = new FakeRedis();
  redis.strings.set('auth:baileys:creds', 'untouched');
  redis.strings.set('wam:other:session:auth', 'other');
  const b = await RedisBackend.open({ redis, prefix: 'wam:mine:session:', flushMs: 5 });
  assert.equal(b.size, 0);
  b.write('auth', 'mine');
  await b.flush();
  await b.destroy();
  assert.equal(redis.strings.get('auth:baileys:creds'), 'untouched');
  assert.equal(redis.strings.get('wam:other:session:auth'), 'other');
  assert.equal(redis.strings.has('wam:mine:session:auth'), false);
});

test('a batch that fails is kept and sent again', async () => {
  const redis = new FakeRedis();
  const errors = [];
  const b = await RedisBackend.open({ redis, prefix: 'p:', flushMs: 5, onError: e => errors.push(e) });
  redis.failNext = true;
  b.write('auth', 'X');
  await b.flush().catch(() => {});
  assert.equal(errors.length, 1);
  assert.equal(b.pending, true);
  await b.flush();
  assert.equal(redis.strings.get('p:auth'), 'X');
});

test('RedisBackend refuses keys outside the contract', async () => {
  const b = await RedisBackend.open({ redis: new FakeRedis(), prefix: 'p:' });
  assert.throws(() => b.write('not-a-key', 'x'));
  assert.throws(() => b.write('auth', 42));
});

test('a file session copies into Redis and compares equal', async () => {
  const dir = tmpDir();
  try {
    const files = new FileBackend({ dir, phone: '5511999999999' });
    files.write('auth', '{"registered":true}');
    files.write('signal', '{"s":1}');
    files.write('pre-key/1', '{"k":1}');

    const redis = new FakeRedis();
    const r = await RedisBackend.open({ redis, prefix: 'wam:x:session:', flushMs: 5 });
    const res = copySession(files, r);
    assert.deepEqual(res.copied, ['auth', 'pre-key/1', 'signal']);
    assert.equal(compareSessions(files, r).ok, true);
    await r.flush();

    const back = await RedisBackend.open({ redis, prefix: 'wam:x:session:' });
    assert.equal(compareSessions(files, back).ok, true);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('sessionFs with nothing mounted is plain fs', () => {
  assert.equal(sessionFs.hasMounts(), false);
  const dir = tmpDir();
  try {
    const file = path.join(dir, '5511.json');
    sessionFs.writeFileSync(file, 'hello');
    assert.equal(fs.readFileSync(file, 'utf8'), 'hello');
    assert.equal(sessionFs.readFileSync(file, 'utf8'), 'hello');
    assert.equal(sessionFs.existsSync(file), true);
    assert.deepEqual(sessionFs.readdirSync(dir), ['5511.json']);
    sessionFs.unlinkSync(file);
    assert.equal(fs.existsSync(file), false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('sessionFs sends a mounted session dir to its backend, not to disk', () => {
  const dir = tmpDir();
  const phone = '5511888888888';
  const backend = new MemoryBackend();
  sessionFs.mount(dir, backend, phone);
  try {
    assert.equal(sessionFs.hasMounts(), true);
    assert.equal(sessionFs.isMounted(dir), true);

    const signal = path.join(dir, phone + '.signal.json');
    const tmp = signal + '.tmp';
    sessionFs.writeFileSync(tmp, '{"v":2}');
    sessionFs.renameSync(tmp, signal);
    assert.equal(backend.read('signal'), '{"v":2}');
    assert.equal(sessionFs.existsSync(tmp), false);
    assert.equal(sessionFs.readFileSync(signal, 'utf8'), '{"v":2}');

    sessionFs.writeFileSync(path.join(dir, phone + '.pre-key-12.json'), 'pk');
    assert.equal(backend.read('pre-key/12'), 'pk');

    sessionFs.writeFileSync(path.join(dir, 'device-list-abc.json'), 'ignored');
    assert.equal(sessionFs.existsSync(path.join(dir, 'device-list-abc.json')), false);

    assert.deepEqual(fs.readdirSync(dir), [], 'nothing reached the disk');

    sessionFs.unlinkSync(signal);
    assert.equal(backend.read('signal'), null);
  } finally {
    sessionFs.unmount(dir);
    fs.rmSync(dir, { recursive: true, force: true });
  }
  assert.equal(sessionFs.hasMounts(), false);
});
