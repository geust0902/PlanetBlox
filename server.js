// PlanetBlox server: static game + WebSocket (rooms, database, accounts). No dependencies.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');
try { fs.mkdirSync(DATA_DIR, { recursive: true }); } catch (e) {}

const backupTokens = new Map();
/* ---------- persistent store ---------- */
// Durable storage: set DATABASE_URL to a free Neon Postgres connection string and data survives restarts.
// Without it, data is kept in a local file (lost when a free Render service restarts).
let store = { docs: {}, users: {}, tokens: {}, wallets: {}, bans: {}, mods: [], times: {}, reports: [], muted: {}, maint: false, maintMusic: false, gstats: {}, roles: {} };
const DBURL = process.env.DATABASE_URL || '';
let SQL_URL = process.env.PB_SQL_URL || '';
let pgPool = null;
if (DBURL && !SQL_URL) {
  try {
    const host = new URL(DBURL).hostname;
    if (/neon\.tech$/.test(host)) SQL_URL = 'https://' + host + '/sql';
    else { const { Pool } = require('pg'); pgPool = new Pool({ connectionString: DBURL, ssl: host.includes('.') ? { rejectUnauthorized: false } : false, max: 3 }); SQL_URL = 'pg'; }
  } catch (e) { console.error('Database setup failed:', e.message); }
}
async function sql(query, params) {
  if (pgPool) return pgPool.query(query, params || []);
  const r = await fetch(SQL_URL, { method: 'POST', headers: { 'Content-Type': 'application/json', 'Neon-Connection-String': DBURL }, body: JSON.stringify({ query, params: params || [] }) });
  if (!r.ok) throw new Error('sql ' + r.status + ' ' + (await r.text()).slice(0, 200));
  return r.json();
}
async function loadStore() {
  if (SQL_URL) {
    await sql('create table if not exists pb_store (k text primary key, v jsonb not null)');
    const r = await sql("select v from pb_store where k = 'main'");
    if (r.rows && r.rows[0]) { const v = typeof r.rows[0].v === 'string' ? JSON.parse(r.rows[0].v) : r.rows[0].v; store = Object.assign(store, v); }
    console.log('Loaded data from database:', Object.keys(store.users).length, 'accounts');
  } else {
    try { store = Object.assign(store, JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); } catch (e) {}
    console.log('Using file storage (data is lost when the server restarts unless a disk or DATABASE_URL is set)');
  }
}
let saveT = null, saving = false, dirty = false;
async function flush() {
  if (saving) { dirty = true; return; }
  saving = true;
  try {
    if (SQL_URL) await sql("insert into pb_store (k, v) values ('main', $1::jsonb) on conflict (k) do update set v = excluded.v", [JSON.stringify(store)]);
    else { fs.writeFileSync(DB_FILE + '.tmp', JSON.stringify(store)); fs.renameSync(DB_FILE + '.tmp', DB_FILE); }
  } catch (e) { console.error('save failed', e.message); dirty = true; }
  saving = false;
  if (dirty) { dirty = false; saveSoon(); }
}
function saveSoon() {
  if (saveT) return;
  saveT = setTimeout(() => { saveT = null; flush(); }, 1500);
}
process.on('SIGTERM', async () => { try { await flush(); } catch (e) {} process.exit(0); });

/* ---------- static files ---------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.ico': 'image/x-icon', '.json': 'application/json' };
const server = http.createServer((req, res) => {
  const u = req.url.split('?')[0];
  if (u.startsWith('/backup')) {
    const t = (new URL(req.url, 'http://x')).searchParams.get('t');
    if (!t || !backupTokens.has(t) || backupTokens.get(t) < Date.now()) { res.writeHead(403); return res.end('expired'); }
    backupTokens.delete(t);
    res.writeHead(200, { 'content-type': 'application/json', 'content-disposition': 'attachment; filename="planetblox-backup-' + new Date().toISOString().slice(0, 10) + '.json"' });
    return res.end(JSON.stringify(store));
  }
  if (u === '/health') { res.writeHead(200); return res.end('ok'); }
  if (u === '/stats') {
    const out = { connections: clients.size, rooms: {} };
    rooms.forEach((r, n) => { out.rooms[n] = [...r.values()].map(e => (nameOf(e.c.uid) || 'guest') + (e.presence.n ? '' : ' (no presence yet)')); });
    res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify(out, null, 1));
  }
  const f = path.join(__dirname, 'public', u === '/' ? 'index.html' : path.normalize(u).replace(/^(\.\.[\/\\])+/, ''));
  if (!f.startsWith(path.join(__dirname, 'public'))) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (err, d) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(f)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(d);
  });
});

/* ---------- minimal WebSocket ---------- */
const clients = new Set();
server.on('upgrade', (req, socket) => {
  if (req.url.split('?')[0] !== '/ws' || !req.headers['sec-websocket-key']) return socket.destroy();
  const accept = crypto.createHash('sha1').update(req.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const c = { socket, buf: Buffer.alloc(0), peer: crypto.randomBytes(6).toString('hex'), uid: null, rooms: new Map(), subs: new Map(), msgs: 0, winStart: Date.now(), frag: null, alive: true };
  clients.add(c);
  if (store.maint) send(c, { t: 'maint', on: true, music: !!store.maintMusic, msg: store.maintMsg || '', by: store.maintBy || '' });
  console.log('[conn] open', c.peer, 'clients=' + clients.size);
  socket.on('data', d => {
    c.buf = Buffer.concat([c.buf, d]);
    if (c.buf.length > 4e6) return socket.destroy();
    parseFrames(c);
  });
  socket.on('close', () => drop(c));
  socket.on('error', () => drop(c));
});
function parseFrames(c) {
  for (;;) {
    const b = c.buf; if (b.length < 2) return;
    const fin = !!(b[0] & 0x80), op = b[0] & 15, masked = !!(b[1] & 0x80); let len = b[1] & 127, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > 2e6) return c.socket.destroy();
    if (!masked) return c.socket.destroy();
    if (b.length < off + 4 + len) return;
    const mask = b.slice(off, off + 4), p = Buffer.from(b.slice(off + 4, off + 4 + len));
    for (let i = 0; i < p.length; i++) p[i] ^= mask[i & 3];
    c.buf = b.slice(off + 4 + len);
    if (op === 8) { try { c.socket.end(); } catch (e) {} return; }
    if (op === 9) { frame(c, 10, p); continue; }
    if (op === 10) { c.alive = true; continue; }
    if (op === 1 || op === 0 || op === 2) {
      c.frag = c.frag ? Buffer.concat([c.frag, p]) : p;
      if (fin) { const s = c.frag.toString('utf8'); c.frag = null; onText(c, s); }
    }
  }
}
function frame(c, op, p) {
  if (c.socket.destroyed) return;
  const n = p.length; let h;
  if (n < 126) h = Buffer.from([0x80 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  try { c.socket.write(Buffer.concat([h, p])); } catch (e) {}
}
function send(c, o) { frame(c, 1, Buffer.from(JSON.stringify(o))); }
setInterval(() => { clients.forEach(c => { if (!c.alive) return c.socket.destroy(); c.alive = false; frame(c, 9, Buffer.alloc(0)); }); }, 30000);

/* ---------- rooms ---------- */
const rooms = new Map(); // name -> Map(peer -> {c, presence})
function roomSnapshot(name, c) {
  const r = rooms.get(name); if (!r) return [];
  return [...r.entries()].map(([peer, e]) => ({ peer, isMe: peer === c.peer, sameTab: peer === c.peer, presence: e.presence }));
}
function broadcastPeers(name, joined, left) {
  const r = rooms.get(name); if (!r) return;
  r.forEach(e => {
    send(e.c, { t: 'peers', room: name, peers: roomSnapshot(name, e.c), joined: joined.map(p => ({ peer: p, isMe: p === e.c.peer })), left: left.map(p => ({ peer: p, isMe: false })) });
  });
}
function joinRoom(c, name) {
  if (c.rooms.size >= 4) return;
  let r = rooms.get(name); if (!r) rooms.set(name, r = new Map());
  const e = { c, presence: {}, at: Date.now() }; r.set(c.peer, e); c.rooms.set(name, e);
  if (name !== '_lobby' && c.uid) progress(c, 'visit', 1);
  if (name !== '_lobby') console.log('[join]', name, 'peer=' + c.peer, 'user=' + (nameOf(c.uid) || 'guest'), 'now in room=' + r.size);
  broadcastPeers(name, [c.peer], []);
}
function leaveRoom(c, name) {
  const r = rooms.get(name); if (!r || !c.rooms.has(name)) return;
  r.delete(c.peer); c.rooms.delete(name);
  if (name !== '_lobby') console.log('[leave]', name, 'peer=' + c.peer, 'left in room=' + r.size);
  if (!r.size) rooms.delete(name); else broadcastPeers(name, [], [c.peer]);
  // peers leaving: remote listeners also need the left peer's snapshot-less entry
}
function drop(c) {
  if (!clients.has(c)) return;
  clients.delete(c);
  console.log('[conn] close', c.peer, 'clients=' + clients.size);
  [...c.rooms.keys()].forEach(n => leaveRoom(c, n));
}

/* ---------- database ---------- */
const PATH_RE = /^[A-Za-z0-9_\-]{1,64}(\/[A-Za-z0-9_\-]{1,64}){0,5}$/;
const parent = p => p.split('/').slice(0, -1).join('/');
function canRead(c, p) { if (c.uid && isOwner(c.uid)) return true; const m = p.match(/^data\/users\/([^\/]+)/); return !m || m[1] === c.uid; }
function canWrite(c, p) {
  if (!c.uid) return false;
  if (isOwner(c.uid)) return true;
  const s = p.split('/');
  if (s[0] === 'profiles' || s[0] === 'friends' || s[0] === 'games') return s[1] === c.uid && s.length >= 2;
  if (s[0] === 'data' && s[1] === 'users') return s[2] === c.uid && s.length >= 3;
  return false;
}
function listColl(c, coll, where, limit) {
  const depth = coll.split('/').length + 1, pre = coll + '/';
  let out = [];
  for (const k in store.docs) {
    if (k.startsWith(pre) && k.split('/').length === depth && canRead(c, k)) out.push({ id: k.slice(pre.length), data: store.docs[k] });
  }
  if (where) out = out.filter(d => {
    const v = d.data ? d.data[where[0]] : undefined;
    if (where[1] === '==') return v === where[2];
    if (where[1] === 'array-contains') return Array.isArray(v) && v.includes(where[2]);
    return false;
  });
  return out.slice(0, Math.min(limit || 500, 500));
}
function notifyDb(path) {
  clients.forEach(c => c.subs.forEach((s, sid) => {
    if (s.kind === 'doc' ? s.path === path : (parent(path) === s.path || false)) pushSub(c, sid, s);
  }));
}
function pushSub(c, sid, s) {
  if (!canRead(c, s.path + (s.kind === 'doc' ? '' : '/x'))) return send(c, { t: 'snap', sid, docs: [], doc: null });
  if (s.kind === 'doc') send(c, { t: 'snap', sid, doc: { id: s.path.split('/').pop(), exists: s.path in store.docs, data: store.docs[s.path] || null } });
  else send(c, { t: 'snap', sid, docs: listColl(c, s.path, s.where, s.limit) });
}

/* ---------- coins and shop ---------- */
const FREE = { tc: ['#0d69ac', '#c4281c', '#287f47', '#6b327c', '#da8541', '#c4287a'], lc: ['#4b974b', '#1b2a35', '#7c5c46', '#f2f3f3', '#0d69ac', '#6b327c'], hc: ['#2b1d12', '#5a3a22'], sk: ['#f5cd30', '#ffdbac', '#e9b98a'] };
const PREMIUM = { tc: ['#f5cd30', '#f2f3f3', '#1b2a35', '#7c5c46', '#00a6a6', '#a3d9ff', '#ff69b4', '#2ec4b6', '#8b0000', '#ff8c00'], lc: ['#c4281c', '#da8541', '#a3a2a5', '#111111', '#2ec4b6', '#ff69b4'], hc: ['#c9a227', '#c4281c', '#f2f3f3', '#111111', '#6b327c', '#0d69ac', '#ff69b4', '#2ec4b6', '#ff8c00', '#7a7a7a', '#e8d9a0', '#287f47'], sk: ['#c68642', '#8d5524', '#7fc97f'] };
const HAT_PRICE = { none: 0, cap: 50, beanie: 50, tophat: 150, wizard: 200, crown: 500, halo: 350, headphones: 120, party: 60, santa: 90, chef: 100, cat: 110, cowboy: 120, bunny: 140, pirate: 180, viking: 220 };
const HS_PRICE = { short: 0, buzz: 0, bald: 0, ponytail: 0, spiky: 30, long: 40, bun: 40, pigtails: 50, fringe: 50, mohawk: 60, curly: 60, afro: 80 };
const GFX_PRICE = { none: 0, stripes: 40, star: 60, heart: 80, dots: 40, checker: 50, bolt: 60, smiley: 60, skull: 90, flames: 100, rainbow: 120 };
const AC_PRICE = { none: 0, backpack: 80, cape: 120, wings: 300, pet: 250, kitty: 200, dragon: 450, bowtie: 40, scarf: 60, shades: 70, jetpack: 350 };
function priceOf(field, v) {
  if (field === 'ht') return v in HAT_PRICE ? HAT_PRICE[v] : null;
  if (field === 'hs') return v in HS_PRICE ? HS_PRICE[v] : null;
  if (field === 'gf') return v in GFX_PRICE ? GFX_PRICE[v] : null;
  if (field === 'ac') return v in AC_PRICE ? AC_PRICE[v] : null;
  if (!FREE[field]) return null;
  v = String(v).toLowerCase();
  if (FREE[field].includes(v)) return 0;
  if (PREMIUM[field].includes(v)) return 20;
  return null;
}
const today = () => new Date().toISOString().slice(0, 10);
const yesterday = () => new Date(Date.now() - 864e5).toISOString().slice(0, 10);
const QUESTS = [{ id: 'q1', txt: 'Collect 10 coins', key: 'coin', need: 10, reward: 15 }, { id: 'q2', txt: 'Finish an obby', key: 'win', need: 1, reward: 30 }, { id: 'q3', txt: 'Join an online game', key: 'visit', need: 1, reward: 10 }];
function wallet(uid) { const w = store.wallets[uid] || (store.wallets[uid] = { coins: 0, owned: [] }); if (!w.q || w.q.day !== today()) w.q = { day: today(), p: {}, done: [] }; if (!w.daily) w.daily = { last: '', streak: 0 }; return w; }
function dailyInfo(w) { const can = w.daily.last !== today(); const nextStreak = can ? (w.daily.last === yesterday() ? w.daily.streak + 1 : 1) : w.daily.streak; return { can, streak: w.daily.streak, reward: Math.min(100, 20 + 10 * (nextStreak - 1)) }; }
function walletMsg(uid) { const w = wallet(uid); return { t: 'wallet', coins: w.coins, owned: w.owned, badges: w.badges || [], ev: eventInfo(), daily: dailyInfo(w), quests: QUESTS.map(q => ({ id: q.id, txt: q.txt, need: q.need, have: Math.min(q.need, w.q.p[q.key] || 0), reward: q.reward, claimed: w.q.done.includes(q.id) })) }; }
function sendWallet(c) { if (!c.uid) return send(c, { t: 'wallet', coins: 0, owned: [], guest: true }); send(c, walletMsg(c.uid)); }
function progress(c, key, n) { if (!c.uid) return; const w = wallet(c.uid); w.q.p[key] = (w.q.p[key] || 0) + (n || 1); saveSoon(); sendWallet(c); }
function pushWallet(uid) { clients.forEach(c => { if (c.uid === uid) sendWallet(c); }); }
function lookAllowed(uid, d) {
  const w = wallet(uid);
  for (const f of ['tc', 'lc', 'hc', 'sk', 'ht', 'gf', 'ac', 'hs']) {
    if (d[f] === undefined) continue;
    const p = priceOf(f, d[f]); if (p === null) return false;
    if (p > 0 && !w.owned.includes(f + ':' + String(d[f]).toLowerCase())) return false;
  }
  return true;
}
const BADGES = { first_win: 'First Win', win10: '10 Wins', coin100: '100 Coins Collected', coin1000: '1,000 Coins Collected', shopper: 'First Purchase', obby1: 'Beat Obby Run', obby2: 'Beat Obby Level 2', obby3: 'Beat Obby Level 3', trader: 'First Trade', liker: 'First Like', gifter: 'Generous Friend' };
function award(uid, id) {
  const w = wallet(uid); w.badges = w.badges || [];
  if (w.badges.includes(id) || !BADGES[id]) return;
  w.badges.push(id); saveSoon();
  clients.forEach(o => { if (o.uid === uid) send(o, { t: 'note', text: 'Badge unlocked: ' + BADGES[id] }); });
  pushWallet(uid);
}
const FEATURED = ['ht:crown', 'ac:wings', 'gf:flames', 'hs:afro', 'ac:jetpack', 'ht:viking', 'ht:halo', 'gf:rainbow', 'ht:wizard', 'ac:cape'];
function eventInfo() {
  const week = Math.floor(Date.now() / (7 * 864e5)), dow = new Date().getUTCDay();
  return { feat: FEATURED[week % FEATURED.length], dbl: dow === 0 || dow === 6 };
}
function earn(c, k) {
  if (!c.uid) return;
  const now = Date.now(); c.bucket = Math.min(8, (c.bucket === undefined ? 8 : c.bucket) + (now - (c.bt || now)) / 1200); c.bt = now;
  let n = 0;
  if (k === 'coin') { if (c.bucket >= 1) { c.bucket -= 1; n = 1; } }
  else if (k === 'win') { if (now - (c.lastWin || 0) > 20000) { c.lastWin = now; n = 25; } }
  if (!n) return;
  if (eventInfo().dbl) n *= 2;
  const w = wallet(c.uid); w.coins += n; w.q.p[k] = (w.q.p[k] || 0) + 1;
  w.st = w.st || { wins: 0, coins: 0 };
  if (k === 'coin') { w.st.coins++; if (w.st.coins >= 100) award(c.uid, 'coin100'); if (w.st.coins >= 1000) award(c.uid, 'coin1000'); }
  if (k === 'win') { w.st.wins++; award(c.uid, 'first_win'); if (w.st.wins >= 10) award(c.uid, 'win10'); }
  saveSoon(); pushWallet(c.uid);
}
function buy(c, m) {
  const r = (ok, err) => send(c, { t: 'dbr', id: m.id, ok, err });
  if (!c.uid) return r(false, 'not_signed_in');
  const key = String(m.item || ''), i = key.indexOf(':'); if (i < 1) return r(false, 'invalid_argument');
  const f = key.slice(0, i), v = key.slice(i + 1).toLowerCase(); let p = priceOf(f, v);
  if (p === null) return r(false, 'invalid_argument');
  const w = wallet(c.uid), k = f + ':' + v;
  if (k === eventInfo().feat) p = Math.ceil(p / 2);
  if (p === 0 || w.owned.includes(k)) return r(true);
  if (w.coins < p) return r(false, 'not_enough_coins');
  w.coins -= p; w.owned.push(k); saveSoon(); award(c.uid, 'shopper'); pushWallet(c.uid); r(true);
}

function reply(c, m, ok, err, data) { send(c, { t: 'dbr', id: m.id, ok, err, data }); }
function claimDaily(c, m) {
  if (!c.uid) return reply(c, m, false, 'not_signed_in');
  const w = wallet(c.uid), d = dailyInfo(w);
  if (!d.can) return reply(c, m, false, 'already_claimed');
  w.daily.streak = w.daily.last === yesterday() ? w.daily.streak + 1 : 1; w.daily.last = today(); w.coins += d.reward;
  saveSoon(); pushWallet(c.uid); reply(c, m, true, null, { reward: d.reward, streak: w.daily.streak });
}
function claimQuest(c, m) {
  if (!c.uid) return reply(c, m, false, 'not_signed_in');
  const w = wallet(c.uid), q = QUESTS.find(x => x.id === m.qid);
  if (!q || w.q.done.includes(q.id) || (w.q.p[q.key] || 0) < q.need) return reply(c, m, false, 'not_ready');
  w.q.done.push(q.id); w.coins += q.reward; saveSoon(); pushWallet(c.uid); reply(c, m, true, null, { reward: q.reward });
}
function finish(c, m) {
  if (!c.uid) return reply(c, m, false, 'not_signed_in');
  const game = String(m.game || ''), ms = m.ms | 0;
  if (!/^[a-z0-9]{1,16}$/.test(game) || ms < 3000 || ms > 3600000) return reply(c, m, false, 'invalid_argument');
  let ok = false; c.rooms.forEach((e, n) => { if (n.startsWith('pb-' + game + '-') && Date.now() - e.at + 3000 >= ms) ok = true; });
  if (!ok) return reply(c, m, false, 'not_in_game');
  const t = store.times[game] || (store.times[game] = {}), cur = t[c.uid];
  if (!cur || ms < cur.ms) t[c.uid] = { ms, n: nameOf(c.uid) || 'Player' };
  if (game === 'obby') award(c.uid, 'obby1'); if (game === 'obby2') award(c.uid, 'obby2'); if (game === 'obby3') award(c.uid, 'obby3');
  saveSoon(); reply(c, m, true, null, { best: t[c.uid].ms });
}
function timesOf(c, m) {
  const game = String(m.game || ''); const t = store.times[game] || {};
  reply(c, m, true, null, Object.values(t).sort((a, b) => a.ms - b.ms).slice(0, 10));
}
function areFriends(a, b) { const fa = store.docs['friends/' + a], fb = store.docs['friends/' + b]; return !!(fa && fb && (fa.ids || []).includes(b) && (fb.ids || []).includes(a)); }
function gift(c, m) {
  if (!c.uid) return reply(c, m, false, 'not_signed_in');
  const u = store.users[String(m.to || '').toLowerCase()];
  if (!u || u.uid === c.uid) return reply(c, m, false, 'not_found');
  if (!areFriends(c.uid, u.uid)) return reply(c, m, false, 'not_friends');
  const a = wallet(c.uid), b = wallet(u.uid);
  if (m.item) {
    const k = String(m.item);
    if (!a.owned.includes(k)) return reply(c, m, false, 'not_owned');
    if (b.owned.includes(k)) return reply(c, m, false, 'already_has');
    a.owned.splice(a.owned.indexOf(k), 1); b.owned.push(k);
    const p = store.docs['profiles/' + c.uid], f = k.split(':')[0];
    if (p && String(p[f]).toLowerCase() === k.split(':')[1]) { const d = { tc: '#0d69ac', lc: '#4b974b', hc: '#2b1d12', sk: '#f5cd30', ht: 'none', gf: 'none', ac: 'none', hs: 'short' }; p[f] = d[f]; notifyDb('profiles/' + c.uid); }
  } else {
    const n = m.coins | 0;
    if (n < 1 || n > a.coins) return reply(c, m, false, 'not_enough_coins');
    a.coins -= n; b.coins += n;
  }
  saveSoon(); pushWallet(c.uid); pushWallet(u.uid); award(c.uid, 'gifter');
  clients.forEach(o => { if (o.uid === u.uid) send(o, { t: 'note', text: (nameOf(c.uid) || 'A friend') + ' sent you ' + (m.item ? 'an item' : (m.coins | 0) + ' coins') + '!' }); });
  reply(c, m, true);
}

/* ---------- trading (mutual friends only; both sides keep what they offered until the other accepts) ---------- */
const trades = new Map(); let tradeSeq = 1;
function tradeView(t, me) { return { tid: t.tid, from: nameOf(t.from), to: nameOf(t.to), gi: t.gi, gc: t.gc, wi: t.wi, wc: t.wc, mine: t.from === me }; }
function validItem(k) { const i = String(k).indexOf(':'); return i > 0 && (priceOf(k.slice(0, i), k.slice(i + 1)) || 0) > 0; }
function trade(c, m) {
  if (!c.uid) return reply(c, m, false, 'not_signed_in');
  const op = String(m.op || '');
  for (const [id, t] of trades) if (Date.now() - t.ts > 864e5) trades.delete(id);
  if (op === 'list') return reply(c, m, true, null, [...trades.values()].filter(t => t.from === c.uid || t.to === c.uid).map(t => tradeView(t, c.uid)));
  if (op === 'offer') {
    const target = String(m.to || '').toLowerCase().replace(/[^a-z0-9_]/g, ''), u = store.users[target];
    if (!u || u.uid === c.uid) return reply(c, m, false, 'not_found');
    if (!areFriends(c.uid, u.uid)) return reply(c, m, false, 'not_friends');
    const gi = m.gi ? String(m.gi).toLowerCase() : '', wi = m.wi ? String(m.wi).toLowerCase() : '', gc = Math.max(0, m.gc | 0), wc = Math.max(0, m.wc | 0);
    if ((!gi && !gc) || (!wi && !wc)) return reply(c, m, false, 'invalid_argument');
    if ((gi && !validItem(gi)) || (wi && !validItem(wi)) || gc > 1e6 || wc > 1e6) return reply(c, m, false, 'invalid_argument');
    const w = wallet(c.uid); if ((gi && !w.owned.includes(gi)) || gc > w.coins) return reply(c, m, false, 'you_do_not_have_that');
    if ([...trades.values()].filter(t => t.from === c.uid).length >= 5) return reply(c, m, false, 'too_many_offers');
    const t = { tid: tradeSeq++, from: c.uid, to: u.uid, gi, gc, wi, wc, ts: Date.now() }; trades.set(t.tid, t);
    clients.forEach(o => { if (o.uid === u.uid) send(o, { t: 'note', text: (nameOf(c.uid) || 'A friend') + ' sent you a trade offer! Open Friends to see it.' }); });
    return reply(c, m, true);
  }
  const t = trades.get(m.tid | 0); if (!t || (t.from !== c.uid && t.to !== c.uid)) return reply(c, m, false, 'not_found');
  if (op === 'cancel') { trades.delete(t.tid); return reply(c, m, true); }
  if (op === 'accept') {
    if (t.to !== c.uid) return reply(c, m, false, 'not_yours');
    const a = wallet(t.from), b = wallet(t.to);
    if ((t.gi && !a.owned.includes(t.gi)) || t.gc > a.coins) { trades.delete(t.tid); return reply(c, m, false, 'offer_no_longer_valid'); }
    if ((t.wi && !b.owned.includes(t.wi)) || t.wc > b.coins) return reply(c, m, false, 'you_do_not_have_that');
    if ((t.gi && b.owned.includes(t.gi)) || (t.wi && a.owned.includes(t.wi))) return reply(c, m, false, 'already_has');
    if (t.gi) { a.owned.splice(a.owned.indexOf(t.gi), 1); b.owned.push(t.gi); }
    if (t.wi) { b.owned.splice(b.owned.indexOf(t.wi), 1); a.owned.push(t.wi); }
    a.coins += t.wc - t.gc; b.coins += t.gc - t.wc;
    for (const [uid, item] of [[t.from, t.gi], [t.to, t.wi]]) {
      if (!item) continue; const p = store.docs['profiles/' + uid], f = item.split(':')[0];
      if (p && String(p[f]).toLowerCase() === item.split(':')[1]) { const d = { tc: '#0d69ac', lc: '#4b974b', hc: '#2b1d12', sk: '#f5cd30', ht: 'none', gf: 'none', ac: 'none', hs: 'short' }; p[f] = d[f]; notifyDb('profiles/' + uid); }
    }
    trades.delete(t.tid); saveSoon(); pushWallet(t.from); pushWallet(t.to); award(t.from, 'trader'); award(t.to, 'trader');
    clients.forEach(o => { if (o.uid === t.from) send(o, { t: 'note', text: (nameOf(t.to) || 'Your friend') + ' accepted your trade!' }); });
    return reply(c, m, true);
  }
  if (op === 'decline') { if (t.to !== c.uid) return reply(c, m, false, 'not_yours'); trades.delete(t.tid); return reply(c, m, true); }
  return reply(c, m, false, 'invalid_argument');
}

/* ---------- plays and likes ---------- */
function gstat(g) { return store.gstats[g] || (store.gstats[g] = { p: 0, l: {} }); }
function gstatsAll(c, m) {
  const out = {}; for (const g of Object.keys(store.gstats)) { const x = store.gstats[g]; out[g] = { p: x.p, l: Object.keys(x.l).length, me: !!(c.uid && x.l[c.uid]) }; }
  reply(c, m, true, null, out);
}
function like(c, m) {
  if (!c.uid) return reply(c, m, false, 'not_signed_in');
  const g = String(m.game || ''); if (!/^[a-z0-9]{1,16}$/.test(g)) return reply(c, m, false, 'invalid_argument');
  const x = gstat(g); if (x.l[c.uid]) delete x.l[c.uid]; else { x.l[c.uid] = 1; award(c.uid, 'liker'); }
  saveSoon(); reply(c, m, true, null, { l: Object.keys(x.l).length, me: !!x.l[c.uid] });
}

/* ---------- social platform: groups, forums, messages, news, favorites, leaderboards, game passes, developer hub ---------- */
function S() { const x = store.soc || (store.soc = {}); x.groups = x.groups || {}; x.threads = x.threads || []; x.inbox = x.inbox || {}; x.news = x.news || []; x.favs = x.favs || {}; x.passes = x.passes || {}; x.dev = x.dev || {}; x.seq = x.seq || 1; return x; }
const lim = new Map();
function slow(c, k, ms) { const key = c.uid + k, n = Date.now(); if (n - (lim.get(key) || 0) < ms) return true; lim.set(key, n); return false; }
const cln = (t, n) => filterText(String(t == null ? '' : t).replace(/[\u0000-\u001f]/g, ' ').trim().slice(0, n));
const FCATS = { general: 'General', games: 'Games', help: 'Help', feedback: 'Feedback', creators: 'Creators', news: 'Community News' };
function myGames(uid) { const d = store.docs['games/' + uid]; return (d && Array.isArray(d.list)) ? d.list.filter(g => g && g.id) : []; }
function gameOwner(gid) { for (const k of Object.keys(store.docs)) if (k.startsWith('games/') && Array.isArray(store.docs[k].list) && store.docs[k].list.some(g => g && g.id === gid)) return k.slice(6); return null; }
function inboxPush(uid, from, subj, body) { const S1 = S(); const a = S1.inbox[uid] || (S1.inbox[uid] = []); a.unshift({ id: S1.seq++, from, subj: cln(subj, 60), body: cln(body, 600), ts: Date.now(), read: false }); if (a.length > 100) a.length = 100; clients.forEach(o => { if (o.uid === uid) send(o, { t: 'note', text: 'New message from ' + from }); }); }
function gview(g, uid) { return { id: g.id, n: g.n, d: g.d, o: g.o, mc: Object.keys(g.m).length, me: g.m[uid] || 0 }; }
function soc(c, m) {
  const X = S(), op = String(m.op || ''), me = c.uid, name = me ? nameOf(me) : null, lv = me ? roleLevel(me) : 0;
  const R = (d) => reply(c, m, true, null, d), E = (e) => reply(c, m, false, e);
  const needUser = ['gcreate', 'gjoin', 'gleave', 'gpost', 'gdelpost', 'gsetrank', 'gdesc', 'gkick', 'fnew', 'freply', 'fmod', 'msend', 'mread', 'mdel', 'favtoggle', 'pcreate', 'pdelete', 'pbuy', 'newspost', 'newsdel', 'minbox'];
  if (needUser.includes(op) && !me) return E('not_signed_in');
  switch (op) {
    /* ---- groups (ranks: 1 member, 50 officer, 255 owner) ---- */
    case 'gcreate': {
      const n = cln(m.name, 30), d = cln(m.desc, 300); if (n.length < 3) return E('invalid_argument');
      if (Object.values(X.groups).some(g => g.n.toLowerCase() === n.toLowerCase())) return E('name_taken');
      if (Object.values(X.groups).filter(g => g.o === me).length >= 3) return E('too_many_groups');
      const w = wallet(me); if (w.coins < 100) return E('not_enough_coins'); w.coins -= 100; pushWallet(me);
      const id = 'g' + (X.seq++); X.groups[id] = { id, n, d, o: me, m: { [me]: 255 }, wall: [], ts: Date.now() }; saveSoon(); return R({ id });
    }
    case 'glist': {
      const q = String(m.q || '').toLowerCase(); const out = Object.values(X.groups).filter(g => !q || g.n.toLowerCase().includes(q)).sort((a, b) => Object.keys(b.m).length - Object.keys(a.m).length).slice(0, 40).map(g => gview(g, me)); return R(out);
    }
    case 'gget': {
      const g = X.groups[m.x]; if (!g) return E('not_found');
      const members = Object.keys(g.m).map(u => ({ n: nameOf(u) || '?', r: g.m[u] })).sort((a, b) => b.r - a.r).slice(0, 60);
      return R({ g: gview(g, me), owner: nameOf(g.o), members, wall: g.wall.slice(0, 30).map(p => ({ id: p.id, n: p.n, t: p.t, ts: p.ts })) });
    }
    case 'gjoin': { const g = X.groups[m.x]; if (!g) return E('not_found'); if (g.m[me]) return E('already'); if (Object.values(X.groups).filter(x => x.m[me]).length >= 10) return E('too_many_groups'); g.m[me] = 1; saveSoon(); return R(); }
    case 'gleave': { const g = X.groups[m.x]; if (!g || !g.m[me]) return E('not_found'); if (g.o === me) return E('owner_cannot_leave'); delete g.m[me]; saveSoon(); return R(); }
    case 'gpost': { const g = X.groups[m.x]; if (!g || !g.m[me]) return E('not_member'); if (slow(c, 'gp', 3000)) return E('slow_down'); const t = cln(m.text, 200); if (!t) return E('invalid_argument'); g.wall.unshift({ id: X.seq++, u: me, n: name, t, ts: Date.now() }); if (g.wall.length > 60) g.wall.length = 60; saveSoon(); return R(); }
    case 'gdelpost': { const g = X.groups[m.x]; if (!g) return E('not_found'); const i = g.wall.findIndex(p => p.id === m.post); if (i < 0) return E('not_found'); if (g.wall[i].u !== me && (g.m[me] || 0) < 50 && lv < 2) return E('no_permission'); g.wall.splice(i, 1); saveSoon(); return R(); }
    case 'gsetrank': { const g = X.groups[m.x]; if (!g) return E('not_found'); if (g.o !== me && lv < 3) return E('no_permission'); const u = store.users[String(m.user || '').toLowerCase()]; if (!u || !g.m[u.uid] || u.uid === g.o) return E('not_found'); const r = m.rank === 'officer' ? 50 : 1; g.m[u.uid] = r; saveSoon(); return R(); }
    case 'gkick': { const g = X.groups[m.x]; if (!g) return E('not_found'); const u = store.users[String(m.user || '').toLowerCase()]; if (!u || !g.m[u.uid] || u.uid === g.o) return E('not_found'); if ((g.m[me] || 0) <= g.m[u.uid] && lv < 3) return E('no_permission'); if ((g.m[me] || 0) < 50 && lv < 3) return E('no_permission'); delete g.m[u.uid]; saveSoon(); return R(); }
    case 'gdesc': { const g = X.groups[m.x]; if (!g) return E('not_found'); if (g.o !== me && lv < 3) return E('no_permission'); g.d = cln(m.desc, 300); saveSoon(); return R(); }
    /* ---- forums ---- */
    case 'fcats': return R(Object.keys(FCATS).map(k => ({ id: k, n: FCATS[k], c: X.threads.filter(t => t.c === k).length })));
    case 'fthreads': { const cat = String(m.cat || ''); if (!FCATS[cat]) return E('invalid_argument'); const a = X.threads.filter(t => t.c === cat).sort((a, b) => (b.pin ? 1 : 0) - (a.pin ? 1 : 0) || b.last - a.last).slice(0, 40); return R(a.map(t => ({ id: t.id, t: t.t, n: t.n, r: t.p.length - 1, last: t.last, pin: !!t.pin, lock: !!t.lock }))); }
    case 'fthread': { const t = X.threads.find(x => x.id === m.x); if (!t) return E('not_found'); return R({ id: t.id, t: t.t, c: t.c, pin: !!t.pin, lock: !!t.lock, posts: t.p.slice(0, 80).map((p, i) => ({ i, n: p.n, t: p.t, ts: p.ts, role: roleLevel(p.u) })) }); }
    case 'fnew': { const cat = String(m.cat || ''); if (!FCATS[cat]) return E('invalid_argument'); if (cat === 'news' && lv < 2) return E('no_permission'); if (slow(c, 'fn', 20000)) return E('slow_down'); const title = cln(m.title, 70), text = cln(m.text, 800); if (title.length < 3 || !text) return E('invalid_argument'); const id = X.seq++; X.threads.push({ id, c: cat, t: title, n: name, u: me, p: [{ u: me, n: name, t: text, ts: Date.now() }], last: Date.now() }); if (X.threads.length > 600) X.threads.shift(); saveSoon(); return R({ id }); }
    case 'freply': { const t = X.threads.find(x => x.id === m.x); if (!t) return E('not_found'); if (t.lock && lv < 1) return E('locked'); if (slow(c, 'fr', 5000)) return E('slow_down'); const text = cln(m.text, 800); if (!text) return E('invalid_argument'); if (t.p.length >= 200) return E('thread_full'); t.p.push({ u: me, n: name, t: text, ts: Date.now() }); t.last = Date.now(); saveSoon(); return R(); }
    case 'fmod': { if (lv < 1) return E('no_permission'); const i = X.threads.findIndex(x => x.id === m.x); if (i < 0) return E('not_found'); const t = X.threads[i]; if (m.act === 'delete') X.threads.splice(i, 1); else if (m.act === 'pin' && lv >= 2) t.pin = !t.pin; else if (m.act === 'lock') t.lock = !t.lock; else if (m.act === 'delpost' && t.p[m.post | 0] && (m.post | 0) > 0) t.p.splice(m.post | 0, 1); else return E('no_permission'); saveSoon(); return R(); }
    /* ---- messages ---- */
    case 'msend': { const u = store.users[String(m.to || '').toLowerCase()]; if (!u || u.uid === me) return E('not_found'); if (slow(c, 'ms', 8000)) return E('slow_down'); const subj = cln(m.subj, 60) || '(no subject)', body = cln(m.body, 600); if (!body) return E('invalid_argument'); inboxPush(u.uid, name, subj, body); saveSoon(); return R(); }
    case 'minbox': { const a = X.inbox[me] || []; return R(a.slice(0, 60)); }
    case 'mread': { (X.inbox[me] || []).forEach(x => { if (x.id === m.x) x.read = true; }); saveSoon(); return R(); }
    case 'mdel': X.inbox[me] = (X.inbox[me] || []).filter(x => x.id !== m.x); saveSoon(); return R();
    case 'munread': return R({ n: me ? (X.inbox[me] || []).filter(x => !x.read).length : 0 });
    /* ---- news ---- */
    case 'news': return R(X.news.slice(0, 20));
    case 'newspost': { if (lv < 3) return E('no_permission'); const t = cln(m.title, 70), b = cln(m.body, 1000); if (t.length < 3 || !b) return E('invalid_argument'); X.news.unshift({ id: X.seq++, t, b, by: name, ts: Date.now() }); if (X.news.length > 40) X.news.length = 40; saveSoon(); return R(); }
    case 'newsdel': { if (lv < 3) return E('no_permission'); X.news = X.news.filter(n => n.id !== m.x); saveSoon(); return R(); }
    /* ---- favorites ---- */
    case 'favs': return R(me ? (X.favs[me] || []) : []);
    case 'favtoggle': { const g = String(m.game || ''); if (!/^[a-z0-9]{1,16}$/.test(g)) return E('invalid_argument'); const a = X.favs[me] || (X.favs[me] = []); const i = a.indexOf(g); if (i >= 0) a.splice(i, 1); else if (a.length < 100) a.push(g); saveSoon(); return R(a); }
    /* ---- leaderboards ---- */
    case 'board': {
      const rows = Object.keys(store.wallets).map(u => { const w = store.wallets[u]; return { n: nameOf(u), wins: (w.st && w.st.wins) || 0, coins: (w.st && w.st.coins) || 0, badges: (w.badges || []).length, items: (w.owned || []).length }; }).filter(r => r.n);
      const top = k => rows.slice().sort((a, b) => b[k] - a[k]).filter(r => r[k] > 0).slice(0, 10).map(r => ({ n: r.n, v: r[k] }));
      const games = Object.keys(store.gstats).map(g => ({ g, p: store.gstats[g].p || 0, l: Object.keys(store.gstats[g].l || {}).length })).sort((a, b) => b.p - a.p).slice(0, 10);
      return R({ wins: top('wins'), coins: top('coins'), badges: top('badges'), items: top('items'), games });
    }
    /* ---- game passes ---- */
    case 'plist': { const g = String(m.game || ''); const a = X.passes[g] || []; const w = me ? wallet(me) : { passes: [] }; return R(a.map(p => ({ id: p.id, n: p.n, price: p.price, own: (w.passes || []).includes(g + ':' + p.id) }))); }
    case 'pcreate': { const g = String(m.game || ''); if (!myGames(me).some(x => x.id === g)) return E('not_your_game'); const a = X.passes[g] || (X.passes[g] = []); if (a.length >= 5) return E('too_many'); const n = cln(m.name, 30), price = m.price | 0; if (n.length < 2 || price < 1 || price > 5000) return E('invalid_argument'); a.push({ id: 'p' + (X.seq++), n, price }); saveSoon(); return R(); }
    case 'pdelete': { const g = String(m.game || ''); if (!myGames(me).some(x => x.id === g)) return E('not_your_game'); X.passes[g] = (X.passes[g] || []).filter(p => p.id !== m.pass); saveSoon(); return R(); }
    case 'pbuy': {
      const g = String(m.game || ''), p = (X.passes[g] || []).find(x => x.id === m.pass); if (!p) return E('not_found');
      const w = wallet(me); w.passes = w.passes || []; const key = g + ':' + p.id; if (w.passes.includes(key)) return E('already_owned');
      if (w.coins < p.price) return E('not_enough_coins');
      const ow = gameOwner(g); w.coins -= p.price; w.passes.push(key);
      if (ow && ow !== me) { const cut = Math.floor(p.price * 0.9); wallet(ow).coins += cut; const d = X.dev[ow] || (X.dev[ow] = { earned: 0, sales: 0 }); d.earned += cut; d.sales++; pushWallet(ow); inboxPush(ow, 'PlanetBlox', 'Game pass sold', name + ' bought "' + p.n + '" and you earned ' + cut + ' coins.'); }
      saveSoon(); pushWallet(me); return R();
    }
    /* ---- developer hub ---- */
    case 'dev': {
      if (!me) return E('not_signed_in');
      const games = myGames(me).map(g => { const st = store.gstats[g.id] || { p: 0, l: {} }; return { id: g.id, n: g.n || g.id, plays: st.p || 0, likes: Object.keys(st.l || {}).length, passes: (X.passes[g.id] || []).map(p => ({ id: p.id, n: p.n, price: p.price })) }; });
      return R({ games, earned: (X.dev[me] || {}).earned || 0, sales: (X.dev[me] || {}).sales || 0 });
    }
    case 'mypasses': { const w = me ? wallet(me) : { passes: [] }; return R(w.passes || []); }
  }
  return E('invalid_argument');
}
const BAD = ['fuck', 'shit', 'bitch', 'asshole', 'dick', 'pussy', 'cunt', 'nigg', 'fag', 'slut', 'whore', 'porn', 'rape'];
function filterText(t) {
  t = String(t).slice(0, 140);
  const flat = t.toLowerCase().replace(/[^a-z]/g, '');
  if (BAD.some(w => flat.includes(w))) return t.replace(/[A-Za-z0-9@$!]+/g, w => { const f = w.toLowerCase().replace(/[^a-z]/g, ''); return BAD.some(b => f.includes(b)) ? '#'.repeat(w.length) : w; }) .replace(/^$/, '####');
  return t;
}
function report(c, m) {
  if (!c.uid) return reply(c, m, false, 'not_signed_in');
  if (Date.now() - (c.lastReport || 0) < 10000) return reply(c, m, false, 'slow_down');
  c.lastReport = Date.now();
  store.reports.push({ by: nameOf(c.uid), target: String(m.target || '').slice(0, 20), why: String(m.why || '').slice(0, 120), ts: Date.now() });
  if (store.reports.length > 200) store.reports.shift();
  saveSoon(); reply(c, m, true);
}

/* ---------- moderators ---------- */
// Moderators come from the MODS environment variable (comma separated usernames) plus the saved list.
const envMods = () => String(process.env.MODS || '').toLowerCase().split(',').map(x => x.trim()).filter(Boolean);
function nameOf(uid) { const p = store.docs['profiles/' + uid]; return p && p.name; }
const extraMods = () => String(process.env.EXTRA_MODS || '').toLowerCase().split(',').map(x => x.trim()).filter(Boolean);
const ROLE_NAMES = { 0: 'player', 1: 'starter', 2: 'mod', 3: 'admin', 4: 'owner' };
function roleLevel(uid) {
  const n = (nameOf(uid) || '').toLowerCase(); if (!n) return 0;
  if (envMods().includes(n)) return 4;
  store.roles = store.roles || {};
  if (store.roles[n]) return store.roles[n];
  if (extraMods().includes(n) || (store.mods || []).includes(n)) return 2;
  return 0;
}
function isMod(uid) { return roleLevel(uid) >= 1; }
const isOwner = uid => roleLevel(uid) === 4;
function kickUser(uid, ban) {
  clients.forEach(o => { if (o.uid === uid) { send(o, { t: 'kicked', ban: !!ban }); if (ban) o.uid = null; [...o.rooms.keys()].filter(n => n !== '_lobby').forEach(n => leaveRoom(o, n)); } });
}
function deleteAccount(uid) {
  const n = (nameOf(uid) || '').toLowerCase();
  kickUser(uid, true);
  delete store.users[n]; delete store.wallets[uid]; delete store.bans[uid]; delete store.muted[uid];
  for (const t of Object.keys(store.tokens)) if (store.tokens[t].uid === uid) delete store.tokens[t];
  for (const k of Object.keys(store.docs)) if (k === 'profiles/' + uid || k === 'friends/' + uid || k === 'games/' + uid || k.startsWith('games/' + uid + '/') || k.startsWith('data/users/' + uid + '/')) { delete store.docs[k]; notifyDb(k); }
  for (const g of Object.keys(store.times)) delete store.times[g][uid];
  store.mods = (store.mods || []).filter(x => x !== n);
  saveSoon();
}
function handleMod(c, m) {
  const r = (ok, err, data) => send(c, { t: 'dbr', id: m.id, ok, err, data });
  if (!c.uid || !isMod(c.uid)) return r(false, 'not_mod');
  const cmd = String(m.cmd || ''), target = String(m.target || '').toLowerCase().replace(/[^a-z0-9_]/g, '');
  const u = store.users[target], arg = m.arg;
  const myLv = roleLevel(c.uid);
  const NEED = { list: 1, users: 1, clearreports: 1, kick: 1, mute: 1, unmute: 1, ban: 2, unban: 2, deletegame: 2, cleartimes: 2, announce: 2, kill: 2, freeze: 2, unfreeze: 2, heal: 2, speed: 2, bring: 2,
    givecoins: 3, setcoins: 3, giveitem: 3, takeitem: 3, allitems: 3, rename: 3, resetpw: 3, deleteaccount: 3, maintenance: 3, setrole: 3, addmod: 3, removemod: 3, backup: 4, privategames: 4, getdoc: 4, setdoc: 4, deldoc: 4 };
  if (!(cmd in NEED)) return r(false, 'invalid_argument');
  if (myLv < NEED[cmd]) return r(false, 'need_' + ROLE_NAMES[NEED[cmd]]);
  // commands that need no target
  if (cmd === 'list') {
    const online = new Set(); clients.forEach(o => { if (o.uid) online.add(o.uid); });
    return r(true, null, { reports: store.reports.slice(-50).reverse(), bans: Object.keys(store.bans).map(id => nameOf(id)).filter(Boolean), muted: Object.keys(store.muted).filter(id => store.muted[id] > Date.now()).map(id => nameOf(id)).filter(Boolean), mods: [...new Set([...envMods(), ...extraMods(), ...(store.mods || []), ...Object.keys(store.roles || {})])], maintenance: !!store.maint, maintMusic: !!store.maintMusic, maintMsg: store.maintMsg || '', accounts: Object.keys(store.users).length, online: online.size, connections: clients.size, rooms: [...rooms.keys()].filter(n => n !== '_lobby').length });
  }
  if (cmd === 'users') {
    const q = String(m.target || '').toLowerCase().replace(/[^a-z0-9_]/g, '');
    const on = new Set(); clients.forEach(o => { if (o.uid) on.add(o.uid); });
    const out = Object.keys(store.users).filter(n => !q || n.includes(q)).slice(0, 40).map(n => { const id = store.users[n].uid; const w = store.wallets[id]; return { n: nameOf(id) || n, coins: w ? w.coins : 0, items: w ? w.owned.length : 0, mod: isMod(id), owner: isOwner(id), role: roleLevel(id), banned: !!store.bans[id], muted: (store.muted[id] || 0) > Date.now(), online: on.has(id) }; });
    return r(true, null, out);
  }
  if (cmd === 'backup') {
    if (!isOwner(c.uid)) return r(false, 'owner_only');
    const t = crypto.randomBytes(16).toString('hex'); backupTokens.set(t, Date.now() + 120000);
    return r(true, null, { url: '/backup?t=' + t });
  }
  if (cmd === 'privategames') {
    if (!isOwner(c.uid)) return r(false, 'owner_only');
    const out = [];
    for (const k of Object.keys(store.docs)) {
      const mm = /^data\/users\/([^\/]+)\/g_(.+)$/.exec(k); if (!mm) continue;
      const g = store.docs[k] && store.docs[k].meta; if (!g) continue;
      out.push({ ou: mm[1], on: nameOf(mm[1]) || '?', id: g.id, n: g.n, d: g.d, tpl: g.tpl, nb: g.nb, ts: g.ts });
    }
    return r(true, null, out);
  }
  if (cmd === 'getdoc' || cmd === 'setdoc' || cmd === 'deldoc') {
    if (!isOwner(c.uid)) return r(false, 'owner_only');
    const p = String(m.path || ''); if (!PATH_RE.test(p)) return r(false, 'invalid_argument');
    if (cmd === 'getdoc') return r(true, null, store.docs[p] === undefined ? null : store.docs[p]);
    if (cmd === 'deldoc') { delete store.docs[p]; saveSoon(); notifyDb(p); return r(true); }
    let v; try { v = typeof m.arg === 'string' ? JSON.parse(m.arg) : m.arg; } catch (e) { return r(false, 'bad_json'); }
    if (!v || typeof v !== 'object') return r(false, 'invalid_argument');
    store.docs[p] = v; saveSoon(); notifyDb(p); return r(true);
  }
  if (cmd === 'clearreports') { store.reports = []; saveSoon(); return r(true); }
  if (cmd === 'announce') {
    const text = filterText(String(m.arg || m.target || '')).slice(0, 140); if (!text) return r(false, 'invalid_argument');
    clients.forEach(o => send(o, { t: 'note', text: 'ANNOUNCEMENT: ' + text })); return r(true);
  }
  if (cmd === 'maintenance') {
    store.maint = !!arg; store.maintMusic = !!m.music; store.maintMsg = filterText(String(m.msg || '')).slice(0, 300); store.maintBy = nameOf(c.uid) || ''; saveSoon();
    clients.forEach(o => send(o, { t: 'maint', on: store.maint, music: store.maintMusic, msg: store.maintMsg, by: store.maintBy }));
    if (store.maint) clients.forEach(o => { if (!(o.uid && isMod(o.uid))) { [...o.rooms.keys()].filter(n => n !== '_lobby').forEach(n => leaveRoom(o, n)); } });
    return r(true, null, { maintenance: store.maint, music: store.maintMusic });
  }
  if (cmd === 'deletegame') {
    const id = String(m.target || '');
    for (const k of Object.keys(store.docs)) {
      if (/^games\/[^\/]+$/.test(k) && Array.isArray(store.docs[k].list) && store.docs[k].list.some(g => g && g.id === id)) {
        store.docs[k] = Object.assign({}, store.docs[k], { list: store.docs[k].list.filter(g => !(g && g.id === id)) });
        delete store.docs[k + '/b/' + id]; saveSoon(); notifyDb(k); notifyDb(k + '/b/' + id); return r(true);
      }
    }
    return r(false, 'not_found');
  }
  if (cmd === 'cleartimes') { const g = String(m.target || ''); if (store.times[g]) { delete store.times[g]; saveSoon(); return r(true); } return r(false, 'not_found'); }
  // commands that act on a player
  if (!u) return r(false, 'not_found');
  if (u.uid !== c.uid && roleLevel(u.uid) >= myLv) return r(false, roleLevel(u.uid) === 4 ? 'protected_owner' : 'higher_or_equal_role');
  const w = wallet(u.uid);
  switch (cmd) {
    case 'unban': delete store.bans[u.uid]; saveSoon(); return r(true);
    case 'mute': store.muted[u.uid] = Date.now() + 10 * 60 * 1000; saveSoon(); return r(true);
    case 'unmute': delete store.muted[u.uid]; saveSoon(); return r(true);
    case 'kick': kickUser(u.uid, false); return r(true);
    case 'ban':
      store.bans[u.uid] = Date.now(); for (const t of Object.keys(store.tokens)) if (store.tokens[t].uid === u.uid) delete store.tokens[t];
      saveSoon(); kickUser(u.uid, true); return r(true);
    case 'givecoins': { const n = parseInt(arg, 10); if (!Number.isFinite(n) || Math.abs(n) > 1e7) return r(false, 'invalid_argument'); w.coins = Math.max(0, w.coins + n); saveSoon(); pushWallet(u.uid); return r(true, null, { coins: w.coins }); }
    case 'setcoins': { const n = parseInt(arg, 10); if (!Number.isFinite(n) || n < 0 || n > 1e9) return r(false, 'invalid_argument'); w.coins = n; saveSoon(); pushWallet(u.uid); return r(true, null, { coins: w.coins }); }
    case 'giveitem': { const k = String(arg || '').toLowerCase(), i = k.indexOf(':'); if (i < 1 || priceOf(k.slice(0, i), k.slice(i + 1)) === null) return r(false, 'invalid_argument'); if (!w.owned.includes(k)) w.owned.push(k); saveSoon(); pushWallet(u.uid); return r(true); }
    case 'takeitem': { const k = String(arg || '').toLowerCase(); w.owned = w.owned.filter(x => x !== k); saveSoon(); pushWallet(u.uid); return r(true); }
    case 'allitems': { const add = []; for (const f of Object.keys(PREMIUM)) PREMIUM[f].forEach(v => add.push(f + ':' + v)); Object.keys(HAT_PRICE).forEach(v => add.push('ht:' + v)); Object.keys(GFX_PRICE).forEach(v => add.push('gf:' + v)); Object.keys(AC_PRICE).forEach(v => add.push('ac:' + v)); Object.keys(HS_PRICE).forEach(v => add.push('hs:' + v)); add.forEach(k => { if (!w.owned.includes(k)) w.owned.push(k); }); saveSoon(); pushWallet(u.uid); return r(true); }
    case 'resetpw': {
      const pw = String(arg || ''); if (pw.length < 4 || pw.length > 100) return r(false, 'invalid_argument');
      const salt = crypto.randomBytes(16).toString('hex'); store.users[target] = { uid: u.uid, salt, h: hash(pw, salt) };
      for (const t of Object.keys(store.tokens)) if (store.tokens[t].uid === u.uid) delete store.tokens[t];
      saveSoon(); kickUser(u.uid, true); return r(true);
    }
    case 'rename': {
      const nn = clean(arg); if (!/^[A-Za-z0-9_]{3,16}$/.test(nn)) return r(false, 'invalid_argument');
      const lower = nn.toLowerCase(); if (store.users[lower] && lower !== target) return r(false, 'taken');
      const rec = store.users[target]; delete store.users[target]; store.users[lower] = rec; store.mods = (store.mods || []).map(x => x === target ? lower : x); if (store.roles && store.roles[target]) { store.roles[lower] = store.roles[target]; delete store.roles[target]; }
      const p = store.docs['profiles/' + u.uid]; if (p) { p.name = nn; p.lower = lower; notifyDb('profiles/' + u.uid); }
      saveSoon(); kickUser(u.uid, false); return r(true);
    }
    case 'deleteaccount': if (u.uid === c.uid) return r(false, 'cannot_delete_self'); deleteAccount(u.uid); return r(true);
    case 'setrole': case 'addmod': case 'removemod': {
      let lv = cmd === 'addmod' ? 2 : cmd === 'removemod' ? 0 : ({ none: 0, starter: 1, mod: 2, admin: 3 })[String(arg || '').toLowerCase()];
      if (lv === undefined) return r(false, 'invalid_argument');
      if (lv >= myLv) return r(false, 'cannot_give_that_role');
      if (envMods().includes(target)) return r(false, 'protected_owner');
      store.roles = store.roles || {};
      if (lv) store.roles[target] = lv; else delete store.roles[target];
      store.mods = (store.mods || []).filter(x => x !== target);
      if (extraMods().includes(target) && !lv) return r(false, 'set_in_server_settings');
      saveSoon(); clients.forEach(o => { if (o.uid === u.uid) send(o, { t: 'note', text: lv ? 'You are now: ' + ROLE_NAMES[lv] + '. Log out and back in to see your tools.' : 'Your staff role was removed.' }); });
      return r(true);
    }
    case 'kill': case 'freeze': case 'unfreeze': case 'bring': case 'speed': case 'heal': {
      let hit = 0;
      clients.forEach(o => { if (o.uid === u.uid) { hit++; send(o, { t: 'modact', act: cmd, x: Number(m.x) || 0, y: Number(m.y) || 0, z: Number(m.z) || 0, v: Number(arg) || 1 }); } });
      return hit ? r(true) : r(false, 'not_online');
    }
  }
  return r(false, 'invalid_argument');
}

/* ---------- accounts ---------- */
const hash = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
function newToken(uid) { const t = crypto.randomBytes(24).toString('hex'); store.tokens[t] = { uid, ts: Date.now() }; saveSoon(); return t; }
const clean = s => String(s == null ? '' : s).replace(/[^A-Za-z0-9_]/g, '').slice(0, 16);
const authFails = new Map();
function authLimited(c) { const k = c.socket.remoteAddress, n = (authFails.get(k) || 0); return n > 12; }
setInterval(() => authFails.clear(), 10 * 60 * 1000);
function authReply(c, id, uid, token) {
  if (store.maint && !isMod(uid)) return send(c, { t: 'auth', id, ok: false, err: 'The server is in maintenance mode. Please come back soon.' });
  if (store.bans[uid]) return send(c, { t: 'auth', id, ok: false, err: 'This account has been banned.' });
  const prof = store.docs['profiles/' + uid] || null;
  c.uid = uid;
  send(c, { t: 'auth', id, ok: true, uid, token, profile: prof, mod: isMod(uid), owner: isOwner(uid), role: roleLevel(uid) });
  sendWallet(c);
}
function handleAuth(c, m) {
  if (authLimited(c)) return send(c, { t: 'auth', id: m.id, ok: false, err: 'Too many tries. Wait a few minutes.' });
  const fail = e => { authFails.set(c.socket.remoteAddress, (authFails.get(c.socket.remoteAddress) || 0) + 1); send(c, { t: 'auth', id: m.id, ok: false, err: e }); };
  if (m.op === 'resume') {
    const t = store.tokens[m.token];
    if (!t) return send(c, { t: 'auth', id: m.id, ok: false, err: 'expired' });
    return authReply(c, m.id, t.uid, m.token);
  }
  const name = clean(m.name), pw = String(m.pw || '');
  if (!/^[A-Za-z0-9_]{3,16}$/.test(name)) return fail('Use 3 to 16 letters, numbers or underscores.');
  if (pw.length < 4 || pw.length > 100) return fail('Password must be at least 4 characters.');
  const lower = name.toLowerCase();
  if (m.op === 'register') {
    if (store.users[lower]) return fail('That username is taken.');
    if (Object.keys(store.users).length > 20000) return fail('The server is full.');
    const uid = crypto.randomBytes(8).toString('hex'), salt = crypto.randomBytes(16).toString('hex');
    store.users[lower] = { uid, salt, h: hash(pw, salt) };
    store.docs['profiles/' + uid] = { name, lower, ge: m.ge === 'girl' ? 'girl' : 'boy', tc: /^#[0-9a-fA-F]{6}$/.test(m.tc) ? m.tc : '#0d69ac', ts: Date.now() };
    saveSoon(); notifyDb('profiles/' + uid);
    return authReply(c, m.id, uid, newToken(uid));
  }
  const u = store.users[lower];
  if (!u || hash(pw, u.salt) !== u.h) return fail('Wrong username or password.');
  authReply(c, m.id, u.uid, newToken(u.uid));
}

/* ---------- message router ---------- */
function onText(c, s) {
  const now = Date.now();
  if (now - c.winStart > 1000) { c.winStart = now; c.msgs = 0; }
  if (++c.msgs > 120) return;
  let m; try { m = JSON.parse(s); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  switch (m.t) {
    case 'auth': return handleAuth(c, m);
    case 'mod': return handleMod(c, m);
    case 'daily': return claimDaily(c, m);
    case 'claimq': return claimQuest(c, m);
    case 'finish': return finish(c, m);
    case 'times': return timesOf(c, m);
    case 'gift': return gift(c, m);
    case 'report': return report(c, m);
    case 'earn': return earn(c, m.k);
    case 'buy': return buy(c, m);
    case 'logout': if (m.token) { delete store.tokens[m.token]; saveSoon(); } c.uid = null; sendWallet(c); c.subs.forEach((sub, sid) => pushSub(c, sid, sub)); return;
    case 'join': if (store.maint && m.room !== '_lobby' && !(c.uid && isMod(c.uid))) { send(c, { t: 'maint', on: true, music: !!store.maintMusic, msg: store.maintMsg || '', by: store.maintBy || '' }); return; } if (typeof m.room === 'string' && /^[A-Za-z0-9_\-]{1,64}$/.test(m.room) && !c.rooms.has(m.room)) { joinRoom(c, m.room); const gj = /^pb-([a-z0-9]{1,16})-/.exec(m.room); if (gj) { gstat(gj[1]).p++; saveSoon(); } } return;
    case 'trade': return trade(c, m);
    case 'soc': return soc(c, m);
    case 'gstats': return gstatsAll(c, m);
    case 'like': return like(c, m);
    case 'leave': return leaveRoom(c, String(m.room));
    case 'pres': {
      const e = c.rooms.get(m.room); if (!e || !m.p || typeof m.p !== 'object') return;
      if (JSON.stringify(m.p).length > 2000) return;
      m.p.md = c.uid ? roleLevel(c.uid) : 0;
      if (m.p.say) {
        const sy = m.p.say, now2 = Date.now();
        if (!sy || typeof sy.t !== 'string' || now2 - (c.lastSay || 0) < 700) { delete m.p.say; }
        else if (c.uid && store.muted[c.uid] > now2) { delete m.p.say; send(c, { t: 'note', text: 'You are muted by a moderator.' }); }
        else { c.lastSay = now2; m.p.say = { k: sy.k, t: filterText(sy.t) }; }
      }
      Object.assign(e.presence, m.p);
      if (c.uid && roleLevel(c.uid)) e.presence.md = roleLevel(c.uid); else delete e.presence.md;
      if (m.room === '_lobby') return broadcastPeers(m.room, [], []);
      rooms.get(m.room).forEach((o, peer) => { if (peer !== c.peer) send(o.c, { t: 'peers', room: m.room, peers: [{ peer: c.peer, isMe: false, presence: e.presence }], joined: [], left: [] }); });
      return;
    }
    case 'emit': {
      const r = rooms.get(m.room); if (!r || !c.rooms.has(m.room) || !/^[a-z]{1,8}$/.test(m.topic || '')) return;
      if (JSON.stringify(m.data || null).length > 20000) return;
      const gm = /^pb-([a-z0-9]+)-/.exec(m.room);
      if (gm && (m.topic === 'bk' || m.topic === 'bd' || m.topic === 'bp')) {
        const mine = c.uid && store.docs['games/' + c.uid];
        if (c.uid && roleLevel(c.uid) >= 2) { /* mods and above can build anywhere */ } else if (!gm[1].startsWith('u') || !mine || !Array.isArray(mine.list) || !mine.list.some(g => g && g.id === gm[1])) return; // only the creator can build in their own game; built-in games are locked for everyone but mods
      }
      r.forEach((e, peer) => { if (peer !== c.peer) send(e.c, { t: 'ev', room: m.room, topic: m.topic, peer: c.peer, data: m.data }); });
      return;
    }
    case 'sub': {
      if (typeof m.path !== 'string' || !PATH_RE.test(m.path) || c.subs.size > 40) return;
      const s = { kind: m.kind === 'doc' ? 'doc' : 'coll', path: m.path, where: Array.isArray(m.where) ? m.where : null, limit: m.limit | 0 };
      c.subs.set(m.sid, s); pushSub(c, m.sid, s); return;
    }
    case 'unsub': c.subs.delete(m.sid); return;
    case 'db': return handleDb(c, m);
  }
}
function handleDb(c, m) {
  const r = (ok, extra) => send(c, Object.assign({ t: 'dbr', id: m.id, ok }, extra));
  const p = m.path;
  if (typeof p !== 'string' || !PATH_RE.test(p)) return r(false, { err: 'invalid_argument' });
  if (m.op === 'get') { if (!canRead(c, p)) return r(true, { exists: false }); return r(true, { exists: p in store.docs, data: store.docs[p] || null }); }
  if (m.op === 'list') return r(true, { docs: listColl(c, p, m.where || null, m.limit) });
  if (!canWrite(c, p)) return r(false, { err: 'invalid_argument' });
  if (m.op === 'set' || m.op === 'update') {
    const d = m.data; if (!d || typeof d !== 'object' || Array.isArray(d)) return r(false, { err: 'invalid_argument' });
    if (JSON.stringify(d).length > 900000) return r(false, { err: 'quota_exceeded' });
    if (p.startsWith('profiles/') && !lookAllowed(c.uid, d)) return r(false, 'not_owned');
    if (p.startsWith('profiles/') && (d.name !== undefined)) { const cur = store.docs[p]; if (cur && cur.name !== d.name) return r(false, { err: 'invalid_argument' }); }
    store.docs[p] = m.op === 'set' ? d : Object.assign({}, store.docs[p] || {}, d);
  } else if (m.op === 'delete') delete store.docs[p];
  else return r(false, { err: 'invalid_argument' });
  saveSoon(); notifyDb(p); r(true, {});
}

loadStore().catch(e => { console.error('load failed', e.message); if (SQL_URL) process.exit(1); }).then(() => server.listen(PORT, () => console.log('PlanetBlox server on :' + PORT)));
