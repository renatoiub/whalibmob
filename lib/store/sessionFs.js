'use strict';

// The fs the session stores write through.
//
// With nothing mounted it is plain `fs`: every property falls through to the
// real module, so a client without a backend reads and writes the same files
// in the same way as before. Mounting a backend on a session directory sends
// every path inside that directory to the backend instead — the named files to
// their backend key, each pre-key file to `pre-key/<id>`, and anything else
// (temp files the stores assemble a write in, before they rename it into place)
// to a scratch area held in memory.

const realFs = require('fs');
const path   = require('path');

const { FileBackend } = require('./FileBackend');
const { assertBackend } = require('./Backend');

const KEY_SUFFIX    = FileBackend.KEY_SUFFIX;
const PRE_KEY_INFIX = FileBackend.PRE_KEY_INFIX;

// Files the library writes but never reads back. Under a backend they are not
// kept at all.
const DISCARDED_PREFIXES = ['device-list-'];

const mounts = new Map();   // normalised dir → mount
const fds    = new Map();   // fake fd → { mount, name, data, append }
let nextFd   = 0x40000000;

function _norm(p) {
  const r = path.resolve(String(p));
  return process.platform === 'win32' ? r.toLowerCase() : r;
}

function _enoent(syscall, p) {
  const err = new Error(`ENOENT: no such file or directory, ${syscall} '${p}'`);
  err.code = 'ENOENT';
  err.errno = -2;
  err.syscall = syscall;
  err.path = String(p);
  return err;
}

function _eexist(syscall, p) {
  const err = new Error(`EEXIST: file already exists, ${syscall} '${p}'`);
  err.code = 'EEXIST';
  err.errno = -17;
  err.syscall = syscall;
  err.path = String(p);
  return err;
}

function _toString(data, encoding) {
  if (typeof data === 'string') return data;
  if (Buffer.isBuffer(data)) return data.toString(encoding || 'utf8');
  if (ArrayBuffer.isView(data)) return Buffer.from(data.buffer, data.byteOffset, data.byteLength).toString('utf8');
  return String(data);
}

function _encodingOf(opts) {
  if (!opts) return null;
  if (typeof opts === 'string') return opts;
  return opts.encoding || null;
}

class Mount {
  constructor(dir, backend, phone) {
    this.dir      = dir;
    this.backend  = backend;
    this.stem     = String(phone).replace(/\D/g, '');
    this.scratch  = new Map();   // file name → string
    this.byName   = new Map();
    for (const [key, suffix] of Object.entries(KEY_SUFFIX)) {
      this.byName.set(this.stem + suffix, key);
    }
    this.preKeyRe = new RegExp('^' + this.stem.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') +
      PRE_KEY_INFIX.replace(/\./g, '\\.') + '(\\d+)\\.json$');
  }

  keyFor(name) {
    const named = this.byName.get(name);
    if (named) return named;
    const m = this.preKeyRe.exec(name);
    return m ? 'pre-key/' + Number(m[1]) : null;
  }

  nameFor(key) {
    if (key.startsWith('pre-key/')) return this.stem + PRE_KEY_INFIX + key.slice(8) + '.json';
    const suffix = KEY_SUFFIX[key];
    return suffix ? this.stem + suffix : null;
  }

  discarded(name) {
    return DISCARDED_PREFIXES.some(prefix => name.startsWith(prefix));
  }

  read(name) {
    const key = this.keyFor(name);
    if (key) return this.backend.read(key);
    return this.scratch.has(name) ? this.scratch.get(name) : null;
  }

  write(name, value) {
    const key = this.keyFor(name);
    if (key) { this.backend.write(key, value); return; }
    if (this.discarded(name)) return;
    this.scratch.set(name, value);
  }

  remove(name) {
    const key = this.keyFor(name);
    if (key) { this.backend.remove(key); return true; }
    return this.scratch.delete(name);
  }

  exists(name) {
    return this.read(name) !== null;
  }

  list() {
    const names = [];
    for (const key of this.backend.list()) {
      const name = this.nameFor(key);
      if (name) names.push(name);
    }
    for (const name of this.scratch.keys()) names.push(name);
    return names.sort();
  }
}

// The mount a path lives in, and its name there. `dir` is true when the path
// is the mounted directory itself.
function _route(p) {
  if (!mounts.size || typeof p !== 'string') return null;
  const full = _norm(p);
  const own  = mounts.get(full);
  if (own) return { mount: own, name: null, dir: true, path: p };
  const mount = mounts.get(path.dirname(full));
  if (!mount) return null;
  return { mount, name: path.basename(path.resolve(String(p))), dir: false, path: p };
}

function _stat(route, syscall) {
  if (route.dir) {
    return {
      isFile: () => false, isDirectory: () => true, isSymbolicLink: () => false,
      size: 0, mode: 0o40700, mtime: new Date(), mtimeMs: Date.now()
    };
  }
  const value = route.mount.read(route.name);
  if (value === null) throw _enoent(syscall, route.path);
  const size = Buffer.byteLength(value, 'utf8');
  return {
    isFile: () => true, isDirectory: () => false, isSymbolicLink: () => false,
    size, mode: 0o100600, mtime: new Date(), mtimeMs: Date.now()
  };
}

const shim = Object.create(realFs);

shim.existsSync = function existsSync(p) {
  const r = _route(p);
  if (!r) return realFs.existsSync(p);
  return r.dir || r.mount.exists(r.name);
};

shim.accessSync = function accessSync(p, mode) {
  const r = _route(p);
  if (!r) return realFs.accessSync(p, mode);
  if (!r.dir && !r.mount.exists(r.name)) throw _enoent('access', p);
};

shim.statSync = function statSync(p, opts) {
  const r = _route(p);
  if (!r) return realFs.statSync(p, opts);
  try { return _stat(r, 'stat'); }
  catch (err) { if (opts && opts.throwIfNoEntry === false) return undefined; throw err; }
};

shim.lstatSync = function lstatSync(p, opts) {
  const r = _route(p);
  if (!r) return realFs.lstatSync(p, opts);
  try { return _stat(r, 'lstat'); }
  catch (err) { if (opts && opts.throwIfNoEntry === false) return undefined; throw err; }
};

shim.mkdirSync = function mkdirSync(p, opts) {
  const r = _route(p);
  if (!r) return realFs.mkdirSync(p, opts);
  return undefined;
};

shim.chmodSync = function chmodSync(p, mode) {
  const r = _route(p);
  if (!r) return realFs.chmodSync(p, mode);
  if (!r.dir && !r.mount.exists(r.name)) throw _enoent('chmod', p);
};

shim.readdirSync = function readdirSync(p, opts) {
  const r = _route(p);
  if (!r || !r.dir) return realFs.readdirSync(p, opts);
  return r.mount.list();
};

shim.readFileSync = function readFileSync(p, opts) {
  if (typeof p === 'number' && fds.has(p)) {
    const f = fds.get(p);
    const enc = _encodingOf(opts);
    return enc ? f.data : Buffer.from(f.data, 'utf8');
  }
  const r = _route(p);
  if (!r) return realFs.readFileSync(p, opts);
  if (r.dir) throw Object.assign(new Error(`EISDIR: illegal operation on a directory, read`), { code: 'EISDIR' });
  const value = r.mount.read(r.name);
  if (value === null) throw _enoent('open', p);
  const enc = _encodingOf(opts);
  return enc ? value : Buffer.from(value, 'utf8');
};

shim.writeFileSync = function writeFileSync(p, data, opts) {
  if (typeof p === 'number' && fds.has(p)) {
    const f = fds.get(p);
    f.data = (f.append ? f.data : '') + _toString(data, _encodingOf(opts));
    f.append = true;
    return undefined;
  }
  const r = _route(p);
  if (!r) return realFs.writeFileSync(p, data, opts);
  const flag = opts && typeof opts === 'object' ? opts.flag : null;
  if (flag === 'wx' && r.mount.exists(r.name)) throw _eexist('open', p);
  r.mount.write(r.name, _toString(data, _encodingOf(opts)));
  return undefined;
};

shim.appendFileSync = function appendFileSync(p, data, opts) {
  const r = _route(p);
  if (!r) return realFs.appendFileSync(p, data, opts);
  const prev = r.mount.read(r.name) || '';
  r.mount.write(r.name, prev + _toString(data, _encodingOf(opts)));
  return undefined;
};

shim.renameSync = function renameSync(from, to) {
  const a = _route(from);
  const b = _route(to);
  if (!a && !b) return realFs.renameSync(from, to);
  if ((a && a.dir) || (b && b.dir)) {
    throw Object.assign(new Error('a mounted session directory cannot be renamed'), { code: 'EPERM' });
  }
  const value = a ? a.mount.read(a.name) : realFs.readFileSync(from, 'utf8');
  if (value === null) throw _enoent('rename', from);
  if (b) b.mount.write(b.name, value); else realFs.writeFileSync(to, value, 'utf8');
  if (a) a.mount.remove(a.name); else realFs.unlinkSync(from);
  return undefined;
};

shim.unlinkSync = function unlinkSync(p) {
  const r = _route(p);
  if (!r) return realFs.unlinkSync(p);
  if (!r.mount.remove(r.name)) throw _enoent('unlink', p);
  return undefined;
};

shim.rmSync = function rmSync(p, opts) {
  const r = _route(p);
  if (!r) return realFs.rmSync(p, opts);
  if (!r.dir && !r.mount.remove(r.name) && !(opts && opts.force)) throw _enoent('rm', p);
  return undefined;
};

shim.openSync = function openSync(p, flags, mode) {
  const r = _route(p);
  if (!r) return realFs.openSync(p, flags, mode);
  const flag = String(flags || 'r');
  const exists = r.mount.exists(r.name);
  if (flag.includes('x') && exists) throw _eexist('open', p);
  if (flag.startsWith('r') && !exists) throw _enoent('open', p);
  const fd = nextFd++;
  fds.set(fd, {
    mount: r.mount,
    name: r.name,
    data: flag.startsWith('r') || flag.startsWith('a') ? (r.mount.read(r.name) || '') : '',
    append: flag.startsWith('a'),
    write: !flag.startsWith('r') || flag.includes('+'),
    pos: 0
  });
  return fd;
};

shim.readSync = function readSync(fd, buffer, offset, length, position) {
  if (!fds.has(fd)) return realFs.readSync(fd, buffer, offset, length, position);
  const f = fds.get(fd);
  const bytes = Buffer.from(f.data, 'utf8');
  const start = typeof position === 'number' ? position : f.pos;
  const n = Math.max(0, Math.min(length, bytes.length - start));
  bytes.copy(buffer, offset, start, start + n);
  if (typeof position !== 'number') f.pos = start + n;
  return n;
};

shim.writeSync = function writeSync(fd, data, ...rest) {
  if (!fds.has(fd)) return realFs.writeSync(fd, data, ...rest);
  const f = fds.get(fd);
  const text = _toString(data);
  f.data = (f.append ? f.data : '') + text;
  f.append = true;
  return Buffer.byteLength(text, 'utf8');
};

shim.fsyncSync = function fsyncSync(fd) {
  if (!fds.has(fd)) return realFs.fsyncSync(fd);
  return undefined;
};

shim.closeSync = function closeSync(fd) {
  if (!fds.has(fd)) return realFs.closeSync(fd);
  const f = fds.get(fd);
  fds.delete(fd);
  if (f.write) f.mount.write(f.name, f.data);
  return undefined;
};

// Callback forms. Answered on the next turn of the loop, the way fs answers.
function _later(cb, err, value) {
  if (typeof cb === 'function') setImmediate(() => cb(err || null, value));
}

shim.writeFile = function writeFile(p, data, opts, cb) {
  if (typeof opts === 'function') { cb = opts; opts = undefined; }
  if (!_route(p)) return realFs.writeFile(p, data, opts, cb);
  try { shim.writeFileSync(p, data, opts); _later(cb); } catch (err) { _later(cb, err); }
};

shim.readFile = function readFile(p, opts, cb) {
  if (typeof opts === 'function') { cb = opts; opts = undefined; }
  if (!_route(p)) return realFs.readFile(p, opts, cb);
  try { _later(cb, null, shim.readFileSync(p, opts)); } catch (err) { _later(cb, err); }
};

shim.rename = function rename(from, to, cb) {
  if (!_route(from) && !_route(to)) return realFs.rename(from, to, cb);
  try { shim.renameSync(from, to); _later(cb); } catch (err) { _later(cb, err); }
};

shim.unlink = function unlink(p, cb) {
  if (!_route(p)) return realFs.unlink(p, cb);
  try { shim.unlinkSync(p); _later(cb); } catch (err) { _later(cb, err); }
};

/**
 * Send every file of one session directory to a backend.
 *
 * @param {string} dir      the session directory, as the client builds it
 * @param {object} backend  read/write/remove/list, synchronous
 * @param {string} phone    the number the files are named after
 */
function mount(dir, backend, phone) {
  assertBackend(backend, 'session backend');
  const key = _norm(dir);
  const existing = mounts.get(key);
  if (existing && existing.backend === backend) return existing;
  const m = new Mount(key, backend, phone);
  mounts.set(key, m);
  return m;
}

function unmount(dir) {
  return mounts.delete(_norm(dir));
}

function isMounted(dir) {
  return mounts.has(_norm(dir));
}

/** Whether any session is kept somewhere other than its files. */
function hasMounts() {
  return mounts.size > 0;
}

module.exports = shim;
module.exports.mount     = mount;
module.exports.unmount   = unmount;
module.exports.isMounted = isMounted;
module.exports.hasMounts = hasMounts;
