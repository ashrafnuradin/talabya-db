// تەڵەبیە — Cloudflare database (Durable Object + SQLite)
// A small realtime JSON tree that speaks the same ideas as Firebase Realtime Database,
// so the app keeps its own code: ref / set / update / remove / push / on / once / queries.
//
// Storage: one row per "section/child" (e.g. medicines/-Nabc). Big rows are split into parts.

const CHUNK = 400000;                 // characters per stored part (keeps every part well under the 2 MB limit)
const enc = s => String(s);

/* ------------------------------------------------------------------ helpers */
const isObj = v => v !== null && typeof v === 'object';
const segs = p => String(p || '').split('/').filter(Boolean);
const join = a => a.join('/');

// Firebase-like cleanup: arrays become objects, null children vanish, empty objects become null
function norm(v) {
  if (v === undefined || v === null) return null;
  if (Array.isArray(v)) { const o = {}; v.forEach((x, i) => { o[i] = x; }); v = o; }
  if (typeof v === 'number') return Number.isFinite(v) ? v : null;
  if (typeof v !== 'object') return v;
  if (v['.sv'] !== undefined) return v;                       // server value, resolved later
  let n = 0; const o = {};
  for (const k of Object.keys(v)) { const x = norm(v[k]); if (x !== null) { o[k] = x; n++; } }
  return n ? o : null;
}

// Firebase key order: 32-bit integer keys first (numeric), then strings
const INT = /^-?(0|[1-9]\d{0,9})$/;
function keyCmp(a, b) {
  const ia = INT.test(a) && Math.abs(+a) <= 2147483647, ib = INT.test(b) && Math.abs(+b) <= 2147483647;
  if (ia && ib) return (+a) - (+b) || 0;
  if (ia) return -1; if (ib) return 1;
  return a < b ? -1 : a > b ? 1 : 0;
}
function typeRank(v) { return v === null || v === undefined ? 0 : v === false ? 1 : v === true ? 2 : typeof v === 'number' ? 3 : typeof v === 'string' ? 4 : 5; }
function valCmp(a, b) {
  const ra = typeRank(a), rb = typeRank(b); if (ra !== rb) return ra - rb;
  if (ra === 3) return a - b; if (ra === 4) return a < b ? -1 : a > b ? 1 : 0; return 0;
}
function getIn(v, s) { for (const k of s) { if (!isObj(v)) return null; v = v[k]; if (v === undefined) return null; } return v === undefined ? null : v; }

// run a Firebase-style query over an object; returns ordered [key, value] pairs
function runQuery(obj, q) {
  let arr = isObj(obj) ? Object.keys(obj).map(k => [k, obj[k]]) : [];
  const ob = q && q.ob || 'key';
  const sortVal = e => ob === 'child' ? getIn(e[1], segs(q.ch)) : ob === 'value' ? e[1] : e[0];
  const cmp = (x, y) => {
    if (ob === 'key') return keyCmp(x[0], y[0]);
    return valCmp(sortVal(x), sortVal(y)) || keyCmp(x[0], y[0]);
  };
  arr.sort(cmp);
  if (q) {
    const c = (e, bound, bkey) => {
      if (ob === 'key') return keyCmp(e[0], String(bound));
      const r = valCmp(sortVal(e), bound); if (r || bkey === undefined) return r; return keyCmp(e[0], String(bkey));
    };
    if (q.eq !== undefined) arr = arr.filter(e => c(e, q.eq, q.eqk) === 0);
    if (q.sa !== undefined) arr = arr.filter(e => c(e, q.sa, q.sak) >= 0);
    if (q.saf !== undefined) arr = arr.filter(e => c(e, q.saf, q.safk) > 0);
    if (q.ea !== undefined) arr = arr.filter(e => c(e, q.ea, q.eak) <= 0);
    if (q.eb !== undefined) arr = arr.filter(e => c(e, q.eb, q.ebk) < 0);
    if (q.lf) arr = arr.slice(0, q.lf);
    if (q.ll) arr = arr.slice(-q.ll);
  }
  return arr;
}
function passes(q, k, v) { return !q || runQuery({ [k]: v }, Object.assign({}, q, { lf: 0, ll: 0 })).length === 1; }

/* ------------------------------------------------------------------ the database object */
export class TalabyaDB {
  constructor(ctx, env) {
    this.ctx = ctx; this.env = env || {}; this.sql = ctx.storage.sql;
    this.sql.exec('CREATE TABLE IF NOT EXISTS n (p TEXT NOT NULL, i INTEGER NOT NULL, v TEXT NOT NULL, PRIMARY KEY (p, i))');
    this.sql.exec('CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT)');
    try { if (typeof WebSocketRequestResponsePair !== 'undefined') ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong')); } catch (e) {}
  }

  /* ---------- rows ---------- */
  rows(where, ...b) {   // returns Map path -> parsed value (parts joined)
    const out = new Map(), parts = new Map();
    for (const r of this.sql.exec(`SELECT p, i, v FROM n WHERE ${where} ORDER BY p, i`, ...b).toArray()) {
      if (!parts.has(r.p)) parts.set(r.p, []); parts.get(r.p).push(r.v);
    }
    for (const [p, a] of parts) { try { out.set(p, JSON.parse(a.join(''))); } catch (e) {} }
    return out;
  }
  readRow(p) { return this.rows('p = ?', p).get(p) ?? null; }
  writeRow(p, v) {
    this.sql.exec('DELETE FROM n WHERE p = ?', p);
    if (v === null || v === undefined) return;
    const s = JSON.stringify(v);
    for (let i = 0, k = 0; i < s.length; i += CHUNK, k++) this.sql.exec('INSERT INTO n (p, i, v) VALUES (?, ?, ?)', p, k, s.slice(i, i + CHUNK));
  }
  rangeWhere(k) { return ['(p = ? OR (p >= ? AND p < ?))', k, k + '/', k + '0']; }
  topKeys() {
    return this.sql.exec("SELECT DISTINCT CASE WHEN instr(p, '/') > 0 THEN substr(p, 1, instr(p, '/') - 1) ELSE p END AS k FROM n").toArray().map(r => r.k);
  }
  readTop(k) {
    const [w, ...b] = this.rangeWhere(k), m = this.rows(w, ...b);
    if (m.has(k)) return m.get(k);
    if (!m.size) return null;
    const o = {}; for (const [p, v] of m) o[p.slice(k.length + 1)] = v; return o;
  }
  writeTop(k, v) {
    const [w, ...b] = this.rangeWhere(k); this.sql.exec(`DELETE FROM n WHERE ${w}`, ...b);
    if (v === null) return;
    if (!isObj(v)) { this.writeRow(k, v); return; }
    for (const c of Object.keys(v)) this.writeRow(k + '/' + c, v[c]);
  }

  /* ---------- tree read / write ---------- */
  get(path) {
    const s = segs(path);
    if (!s.length) { const o = {}; for (const k of this.topKeys()) { const v = this.readTop(k); if (v !== null) o[k] = v; } return Object.keys(o).length ? o : null; }
    if (s.length === 1) return this.readTop(s[0]);
    const top = this.readRow(s[0]);
    if (top !== null && !isObj(top)) return null;
    return getIn(this.readRow(s[0] + '/' + s[1]), s.slice(2));
  }
  // query on a section uses the row keys directly (fast for the sync log)
  query(path, q) {
    const s = segs(path);
    if (s.length === 1 && (!q.ob || q.ob === 'key') && q.eq === undefined) {
      const k = s[0], lo = k + '/', hi = k + '0';
      const cond = ['p >= ?', 'p < ?'], b = [lo, hi];
      if (q.sa !== undefined) { cond.push('p >= ?'); b.push(lo + q.sa); }
      if (q.saf !== undefined) { cond.push('p > ?'); b.push(lo + q.saf); }
      if (q.ea !== undefined) { cond.push('p <= ?'); b.push(lo + q.ea); }
      if (q.eb !== undefined) { cond.push('p < ?'); b.push(lo + q.eb); }
      let keys = this.sql.exec(`SELECT DISTINCT p FROM n WHERE ${cond.join(' AND ')} ORDER BY p ${q.ll ? 'DESC' : 'ASC'}${q.ll || q.lf ? ' LIMIT ' + (q.ll || q.lf) : ''}`, ...b).toArray().map(r => r.p);
      if (q.ll) keys.reverse();
      if (!keys.length) return [];
      // the keys are one unbroken stretch, so read them with two bounds (no long lists of SQL variables)
      const m = this.rows('p >= ? AND p <= ?', keys[0], keys[keys.length - 1]);
      return runQuery(Object.fromEntries(keys.filter(p => m.has(p)).map(p => [p.slice(lo.length), m.get(p)])), q);
    }
    return runQuery(this.get(path), q);
  }
  resolve(v, s) {          // server values: timestamp and increment
    if (!isObj(v)) return v;
    if (v['.sv'] !== undefined) {
      if (v['.sv'] === 'timestamp') return Date.now();
      if (isObj(v['.sv']) && typeof v['.sv'].increment === 'number') { const cur = this.get(join(s)); return (typeof cur === 'number' ? cur : 0) + v['.sv'].increment; }
      return null;
    }
    const o = {}; for (const k of Object.keys(v)) o[k] = this.resolve(v[k], s.concat(k)); return o;
  }
  setAt(path, value) {     // value must be normalized + resolved
    const s = segs(path);
    if (!s.length) { this.sql.exec('DELETE FROM n'); if (isObj(value)) for (const k of Object.keys(value)) this.writeTop(k, value[k]); return; }
    if (s.length === 1) { this.writeTop(s[0], value); return; }
    const top = this.readRow(s[0]); if (top !== null) this.sql.exec('DELETE FROM n WHERE p = ?', s[0]);   // a plain value becomes a folder
    const rp = s[0] + '/' + s[1];
    if (s.length === 2) { this.writeRow(rp, value); return; }
    let row = this.readRow(rp); if (!isObj(row)) row = {};
    let cur = row; const rest = s.slice(2);
    for (let i = 0; i < rest.length - 1; i++) { if (!isObj(cur[rest[i]])) cur[rest[i]] = {}; cur = cur[rest[i]]; }
    if (value === null) delete cur[rest[rest.length - 1]]; else cur[rest[rest.length - 1]] = value;
    this.writeRow(rp, norm(row));
  }

  /* ---------- subscriptions ---------- */
  subsAll() {
    const out = [];
    for (const ws of this.ctx.getWebSockets()) { const a = this.att(ws); for (const id of Object.keys(a.subs || {})) out.push({ ws, id, s: a.subs[id] }); }
    return out;
  }
  att(ws) { try { return ws.deserializeAttachment() || { subs: {} }; } catch (e) { return { subs: {} }; } }
  send(ws, m) { try { ws.send(JSON.stringify(m)); } catch (e) {} }

  // apply a list of [path, value] writes atomically and tell every listener what changed
  write(list) {
    const subs = this.subsAll();
    const rel = (a, b) => a === b || b.startsWith(a ? a + '/' : '') || a.startsWith(b ? b + '/' : '');
    const touched = subs.filter(x => list.some(([p]) => rel(segs(x.s.p).join('/'), segs(p).join('/'))));
    // what existed before (for child_added)
    const before = new Map();
    for (const x of touched) if (x.s.ev === 'child_added') {
      const sp = segs(x.s.p), keys = new Set();
      for (const [p] of list) {
        const ps = segs(p);
        if (ps.length > sp.length) keys.add(ps[sp.length]);
        else { const v = this.get(join(sp)); if (isObj(v)) Object.keys(v).forEach(k => keys.add(k)); keys.add('*all*'); }
      }
      const ex = {}; for (const k of keys) if (k !== '*all*') ex[k] = this.get(join(sp.concat(k))) !== null;
      before.set(x, { keys, ex });
    }
    const run = () => { for (const [p, v] of list) this.setAt(p, norm(this.resolve(norm(v), segs(p)))); };
    if (this.ctx.storage.transactionSync) this.ctx.storage.transactionSync(run); else run();
    // tell listeners
    const valueCache = new Map();
    for (const x of touched) {
      const sp = join(segs(x.s.p));
      if (x.s.ev === 'value') {
        const key = sp + '|' + JSON.stringify(x.s.q || null);
        if (!valueCache.has(key)) valueCache.set(key, x.s.q ? { r: this.query(sp, x.s.q) } : { v: this.get(sp) });
        this.send(x.ws, Object.assign({ t: 'v', s: x.id }, valueCache.get(key)));
      } else if (x.s.ev === 'child_added') {
        const b = before.get(x), add = [];
        let keys = [...b.keys].filter(k => k !== '*all*');
        if (b.keys.has('*all*')) { const v = this.get(sp); if (isObj(v)) keys = Object.keys(v); }
        for (const k of keys) {
          if (b.ex[k]) continue;
          const v = this.get(sp ? sp + '/' + k : k); if (v === null) continue;
          if (passes(x.s.q, k, v)) add.push([k, v]);
        }
        add.sort((a, c) => keyCmp(a[0], c[0]));
        if (add.length) this.send(x.ws, { t: 'ca', s: x.id, r: add });
      }
    }
  }

  /* ---------- requests ---------- */
  handle(ws, m) {
    const reply = o => this.send(ws, Object.assign({ i: m.i }, o));
    try {
      switch (m.o) {
        case 'get': return reply(m.q ? { r: this.query(m.p, m.q) } : { v: this.get(m.p) });
        case 'set': this.write([[m.p, m.v]]); return reply({ ok: 1 });
        case 'upd': {
          if (!isObj(m.v)) return reply({ ok: 1 });
          const base = segs(m.p); this.write(Object.keys(m.v).map(k => [join(base.concat(segs(k))), m.v[k]])); return reply({ ok: 1 });
        }
        case 'sub': {
          const a = this.att(ws); a.subs = a.subs || {}; a.subs[m.s] = { p: m.p, q: m.q || null, ev: m.ev };
          ws.serializeAttachment(a);
          if (m.ev === 'value') return this.send(ws, Object.assign({ t: 'v', s: m.s }, m.q ? { r: this.query(m.p, m.q) } : { v: this.get(m.p) }));
          if (m.ev === 'child_added') { const r = m.q ? this.query(m.p, m.q) : runQuery(this.get(m.p), null); return this.send(ws, { t: 'ca', s: m.s, r, first: 1 }); }
          return;
        }
        case 'unsub': { const a = this.att(ws); if (a.subs) { delete a.subs[m.s]; ws.serializeAttachment(a); } return; }
        case 'stats': {
          const o = {}; for (const k of this.topKeys()) { const v = this.readTop(k); o[k] = { n: isObj(v) ? Object.keys(v).length : 1, len: JSON.stringify(v).length }; }
          return reply({ v: o });
        }
        case 'imp': {
          const tok = this.env.IMPORT_TOKEN;
          if (!tok || m.tok !== tok) return reply({ e: 'IMPORT_TOKEN هەڵەیە' });
          if (this.sql.exec("SELECT v FROM meta WHERE k = 'locked'").toArray().length) return reply({ e: 'گواستنەوە پێشتر تەواو بووە — کۆپیکردنی نوێ داخراوە' });
          if (m.reset) this.sql.exec('DELETE FROM n');
          if (m.items) for (const [p, v] of m.items) this.setAt(p, norm(v));
          return reply({ ok: 1 });
        }
        case 'lock': {   // after the final move nobody can overwrite the data with a new copy
          if (!this.env.IMPORT_TOKEN || m.tok !== this.env.IMPORT_TOKEN) return reply({ e: 'IMPORT_TOKEN هەڵەیە' });
          this.sql.exec("INSERT OR REPLACE INTO meta (k, v) VALUES ('locked', ?)", String(Date.now())); return reply({ ok: 1 });
        }
        default: return reply({ e: 'unknown op' });
      }
    } catch (e) { return reply({ e: String(e && e.message || e) }); }
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname.endsWith('/export')) {
      if (!this.env.IMPORT_TOKEN || url.searchParams.get('tok') !== this.env.IMPORT_TOKEN) return new Response('forbidden', { status: 403 });
      return new Response(JSON.stringify(this.get('') || {}), { headers: { 'content-type': 'application/json', 'content-disposition': 'attachment; filename="talabya-backup.json"' } });
    }
    if (request.headers.get('Upgrade') !== 'websocket') return new Response('talabya db ok');
    const pair = new WebSocketPair(); const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server); server.serializeAttachment({ subs: {} });
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, data) {
    if (data === 'ping') { try { ws.send('pong'); } catch (e) {} return; }
    let m; try { m = JSON.parse(data); } catch (e) { return; }
    if (Array.isArray(m)) m.forEach(x => this.handle(ws, x)); else this.handle(ws, m);
  }
  webSocketClose(ws) { try { ws.close(); } catch (e) {} }
  webSocketError() {}
}

/* ------------------------------------------------------------------ worker entry */
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const cors = { 'access-control-allow-origin': '*' };
    if (env.APP_KEY && url.searchParams.get('k') !== env.APP_KEY) return new Response('forbidden', { status: 403, headers: cors });
    const stub = env.DB.get(env.DB.idFromName('main'));
    const r = await stub.fetch(request);
    if (r.status === 101) return r;
    const h = new Headers(r.headers); h.set('access-control-allow-origin', '*');
    return new Response(r.body, { status: r.status, headers: h });
  }
};
