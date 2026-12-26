'use strict';
/**
 * 本机 ↔ 安卓 的共享目录双向同步
 *
 * 没有 root 的情况下无法真正「挂载」目录，所以采用增量同步：
 * 默认手动同步。自动模式仅在应用窗口打开期间轮询，不传播删除。
 */
const fs = require('fs');
const path = require('path');
const store = require('./store');

const { shellPath } = require('./adb');
const { randomUUID } = require('crypto');
const MiB = 1024 * 1024;

function validPath(rel) {
  return typeof rel === 'string' && rel.split('/').every(part => part && !part.startsWith('.')
    && !/[<>:"\\|?*\x00-\x1f]|[. ]$/.test(part)
    && !/^(con|prn|aux|nul|com[1-9]|lpt[1-9])(\.|$)/i.test(part));
}

function walk(dir, base = dir, out = []) {
  for (const it of fs.readdirSync(dir, { withFileTypes: true })) {
    if (!validPath(it.name) || it.isSymbolicLink()) continue;
    const full = path.join(dir, it.name);
    if (it.isDirectory()) walk(full, base, out);
    else if (it.isFile()) {
      const st = fs.statSync(full);
      out.push({ abs: full, rel: path.relative(base, full).split(path.sep).join('/'), mtime: st.mtimeMs, size: st.size });
    }
  }
  return out;
}

// 分段检查父目录，避免跟随共享目录内的联接。覆盖前再核对一次本机文件。
function destination(base, rel, expected) {
  const parts = rel.split('/');
  let dir = base;
  for (const part of parts.slice(0, -1)) {
    dir = path.join(dir, part);
    if (!fs.existsSync(dir)) fs.mkdirSync(dir);
    const st = fs.lstatSync(dir);
    if (st.isSymbolicLink() || !st.isDirectory()) throw new Error('Invalid shared folder');
  }
  const file = path.join(dir, parts.at(-1));
  const st = fs.lstatSync(file, { throwIfNoEntry: false });
  if (st ? !st.isFile() || st.size !== expected?.size || st.mtimeMs !== expected?.mtime : expected) {
    throw new Error('Local file changed');
  }
  return file;
}

async function pullFile(client, remote, root, row, expected, timeout) {
  const file = destination(root, row.rel, expected);
  const tmp = path.join(path.dirname(file), '.apkstart-' + randomUUID() + '.part');
  try {
    await client.pull(remote, tmp, timeout);
    const st = fs.lstatSync(tmp);
    if (!st.isFile() || st.size !== row.size) throw new Error('Incomplete download');
    destination(root, row.rel, expected);
    fs.renameSync(tmp, file);
    return st.mtimeMs;
  } finally {
    fs.rmSync(tmp, { force: true });
  }
}

class Sharer {
  constructor(runtime) {
    this.runtime = runtime;
    this.stateFile = path.join(store.DATA_DIR, 'shared-state.json');
    this._busy = false;
    this._timer = null;
    this._lastError = '';
  }

  get localDir() { return store.getSettings().sharedDir; }
  get remoteDir() { return store.getSettings().deviceSharedDir; }

  loadState() {
    try { return JSON.parse(fs.readFileSync(this.stateFile, 'utf8')); } catch (_) { return {}; }
  }

  saveState(s) {
    const tmp = this.stateFile + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(s));
    fs.renameSync(tmp, this.stateFile);
  }

  async sync({ onLog = () => {} } = {}) {
    if (this._busy) return { skipped: true };
    this._busy = true;
    const result = { pushed: 0, pulled: 0, oversized: 0, errors: [] };
    try {
      const client = this.runtime.client();
      const limit = store.getSettings().syncLimitMiB;
      const max = ([512, 1024, 4096, 8192].includes(limit) ? limit : 512) * MiB;
      const local = this.localDir;
      const base = this.remoteDir.replace(/\/+$/, '');
      if (!path.isAbsolute(local) || !/^\/(sdcard|storage\/emulated\/0)\/.+/.test(base)
          || !validPath(base.slice(1))) throw new Error('Invalid shared folder');
      if (!(await client.isOnline())) throw new Error('ADB offline');
      fs.mkdirSync(local, { recursive: true });
      await client.shellMkdir(base);
      const snapshot = this.loadState();
      const pair = JSON.stringify([local, base]);
      const old = snapshot?.pair === pair ? snapshot.files : null;
      const state = Object.create(null);
      const localFiles = new Map(walk(local).map(f => [f.rel, f]));
      const remoteFiles = new Map();
      const rows = (client.listRemoteStat ? await client.listRemoteStat(base).catch(() => null) : null)
        ?? await this.listRemoteRecursive(client, base);
      for (const row of rows) {
        if (!validPath(row.rel) || !Number.isSafeInteger(row.size) || row.size < 0) {
          result.errors.push('Invalid file: ' + row.rel);
          continue;
        }
        remoteFiles.set(row.rel, row);
      }
      // Windows 文件名不区分大小写，同名冲突或两端均有修改时保留双方原件。
      const names = new Set([...localFiles.keys(), ...remoteFiles.keys()]);
      const folded = new Set(), duplicates = new Set();
      for (const rel of names) {
        const key = rel.toLowerCase();
        if (folded.has(key)) duplicates.add(key);
        folded.add(key);
      }
      for (const rel of names) {
        const l = localFiles.get(rel), r = remoteFiles.get(rel);
        const prev = old && Object.hasOwn(old, rel) ? old[rel] : null;
        if (prev) state[rel] = prev;
        const up = l && (!prev || l.size !== prev.size || l.mtime !== prev.lmtime);
        const down = r && (!prev || r.size !== prev.size || (r.mtime && prev.rmtime && r.mtime !== prev.rmtime));
        if (!up && !down) continue;
        const size = Math.max(l?.size || 0, r?.size || 0);
        if (size > max) { result.oversized++; continue; }
        if (duplicates.has(rel.toLowerCase()) || (up && down)) {
          result.errors.push('Conflict: ' + rel);
          continue;
        }
        const remote = base + '/' + rel;
        const timeout = Math.max(180000, Math.ceil(size / MiB) * 1000);
        try {
          if (up) {
            await client.shellMkdir(path.posix.dirname(remote));
            const mtime = await client.pushShared(l.abs, remote, l.size, timeout);
            state[rel] = { size: l.size, lmtime: l.mtime, rmtime: mtime };
            result.pushed++;
          } else {
            const mtime = await pullFile(client, remote, local, r, l, timeout);
            state[rel] = { size: r.size, lmtime: mtime, rmtime: r.mtime || 0 };
            result.pulled++;
          }
        } catch (e) {
          result.errors.push(rel + ': ' + e.message);
        }
      }
      this.saveState({ pair, files: state });
      this._lastError = result.errors[0] || '';
      if (this._lastError) onLog(this._lastError);
      return result;
    } catch (e) {
      this._lastError = e.message;
      return { ...result, error: e.message };
    } finally {
      this._busy = false;
    }
  }

  async listRemoteRecursive(client, base, prefix = '', depth = 0, out = []) {
    if (depth > 6) return out;
    // 优先一次 find + stat 拿全量（比逐目录 ls -l 快，也不受日期格式差异影响）
    if (depth === 0 && !prefix) {
      try {
        const text = await client.shell(
          `cd ${shellPath(base)} 2>/dev/null && find . -type f -exec stat -c '%s|%Y|%n' {} + 2>/dev/null`,
        );
        const rows = String(text).split('\n').map((l) => l.trim()).filter(Boolean)
          .map((l) => /^(\d+)\|(\d+)\|(.+)$/.exec(l))
          .filter(Boolean)
          .map((m) => ({ rel: m[3].replace(/^\.\//, ''), size: Number(m[1]), mtime: Number(m[2]) * 1000 }));
        if (rows.length) return rows;
      } catch (_) { /* 落到 ls 解析 */ }
    }
    const items = await client.listRemote(prefix ? `${base}/${prefix}` : base);
    for (const it of items) {
      if (!validPath(it.name)) continue;
      const rel = prefix ? `${prefix}/${it.name}` : it.name;
      if (it.isDir) {
        // eslint-disable-next-line no-await-in-loop
        await this.listRemoteRecursive(client, base, rel, depth + 1, out);
      } else {
        out.push({ rel, size: it.size, mtime: 0 });
      }
    }
    return out;
  }

  start(intervalMs = 8000) {
    if (this._timer) return;
    this._timer = setInterval(() => {
      if (store.getSettings().autoSync === true) this.sync().catch(() => {});
    }, intervalMs);
    if (this._timer.unref) this._timer.unref();
  }

  stop() {
    if (this._timer) clearInterval(this._timer);
    this._timer = null;
  }

  get lastError() { return this._lastError; }
}

module.exports = { Sharer };
