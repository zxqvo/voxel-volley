// Voxel Volley game server: serves the game, matchmaking (casual + ranked), Elo ratings,
// leaderboard and a message relay between matched players. Zero dependencies (Node 18+).
// Run:  node server.js      (PORT env var supported, default 8790)
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 8790;
const GAME = path.join(__dirname, 'index.html');
const DB_FILE = process.env.DB_FILE || path.join(__dirname, 'ratings.json');

// ---------- ratings storage ----------
let db = {};
try { db = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); } catch (e) {}
let saveTimer = null;
function saveDB() { clearTimeout(saveTimer); saveTimer = setTimeout(() => fs.writeFile(DB_FILE, JSON.stringify(db), () => {}), 400); }
const clean = s => String(s || 'Player').replace(/[^\w\- ]/g, '').trim().slice(0, 12) || 'Player';
function getPlayer(id, name) {
  let p = db[id];
  if (!p) p = db[id] = { id, name, rating: 1000, games: 0, wins: 0 };
  p.name = name; return p;
}

// ---------- http (game + api) ----------
const cors = { 'Access-Control-Allow-Origin': '*' };
const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (u.pathname === '/api/health') { res.writeHead(200, { ...cors, 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (u.pathname === '/api/leaderboard') {
    const top = Object.values(db).filter(p => p.games > 0).sort((a, b) => b.rating - a.rating).slice(0, 25)
      .map(p => ({ name: p.name, rating: Math.round(p.rating), games: p.games, wins: p.wins }));
    res.writeHead(200, { ...cors, 'Content-Type': 'application/json' }); return res.end(JSON.stringify(top));
  }
  if (u.pathname === '/' || u.pathname === '/index.html') {
    return fs.readFile(GAME, (e, d) => { if (e) { res.writeHead(500); return res.end('game file missing'); } res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(d); });
  }
  res.writeHead(404); res.end('not found');
});

// ---------- minimal WebSocket implementation ----------
const clients = new Set();
class Client {
  constructor(sock) {
    this.sock = sock; this.buf = Buffer.alloc(0); this.alive = true;
    sock.setNoDelay(true);
    sock.on('data', d => this.onData(d));
    sock.on('close', () => onClose(this));
    sock.on('error', () => {});
    clients.add(this);
  }
  onData(d) {
    this.buf = Buffer.concat([this.buf, d]);
    for (;;) {
      if (this.buf.length < 2) return;
      const b0 = this.buf[0], b1 = this.buf[1], op = b0 & 15, masked = b1 & 128;
      let len = b1 & 127, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10; }
      if (len > 512 * 1024) { this.sock.destroy(); return; }
      const mOff = off; if (masked) off += 4;
      if (this.buf.length < off + len) return;
      let payload = Buffer.from(this.buf.subarray(off, off + len));
      if (masked) { const m = this.buf.subarray(mOff, mOff + 4); for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3]; }
      this.buf = this.buf.subarray(off + len);
      if (op === 8) { this.sock.end(); return; }
      if (op === 9) { this.frame(payload, 10); continue; }
      if (op === 10) { this.alive = true; continue; }
      if (op === 1) { let msg; try { msg = JSON.parse(payload.toString('utf8')); } catch (e) { continue; } try { onMsg(this, msg); } catch (e) { console.error(e); } }
    }
  }
  frame(data, op = 1) {
    if (this.sock.destroyed) return;
    const p = Buffer.isBuffer(data) ? data : Buffer.from(data);
    let h;
    if (p.length < 126) h = Buffer.from([128 | op, p.length]);
    else if (p.length < 65536) { h = Buffer.alloc(4); h[0] = 128 | op; h[1] = 126; h.writeUInt16BE(p.length, 2); }
    else { h = Buffer.alloc(10); h[0] = 128 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(p.length), 2); }
    this.sock.write(Buffer.concat([h, p]));
  }
  send(o) { this.frame(JSON.stringify(o)); }
}
server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket') { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  new Client(sock);
});
// keep-alive pings (also keeps proxies from closing idle sockets)
setInterval(() => { for (const c of clients) { if (!c.alive) { c.sock.destroy(); continue; } c.alive = false; c.frame(Buffer.alloc(0), 9); } }, 25000);

// ---------- matchmaking ----------
const queues = { ranked: [], casual: [] };
let matchSeq = 1;
function leaveQueue(c) { for (const q of Object.values(queues)) { const i = q.indexOf(c); if (i >= 0) q.splice(i, 1); } c.q = null; }
function gapWindow(c) { return 100 + Math.floor((Date.now() - c.qT) / 5000) * 60; } // rating gap widens while waiting
function tryMatch(name) {
  const q = queues[name];
  for (let i = 0; i < q.length; i++) for (let j = i + 1; j < q.length; j++) {
    const a = q[i], b = q[j];
    if (a.qSize !== b.qSize) continue;
    if (name === 'ranked') { const gap = Math.abs(a.p.rating - b.p.rating); if (gap > Math.max(gapWindow(a), gapWindow(b))) continue; }
    q.splice(j, 1); q.splice(i, 1); a.q = b.q = null;
    const m = { id: matchSeq++, a, b, ranked: name === 'ranked', size: a.qSize, reports: {}, done: false, start: Date.now() };
    a.match = b.match = m;
    a.send({ t: 'match', role: 'host', matchId: m.id, ranked: m.ranked, size: m.size, opp: { name: b.p.name, rating: Math.round(b.p.rating) } });
    b.send({ t: 'match', role: 'guest', matchId: m.id, ranked: m.ranked, size: m.size, opp: { name: a.p.name, rating: Math.round(a.p.rating) } });
    console.log(`match #${m.id} ${name} ${a.p.name} vs ${b.p.name}`);
    return tryMatch(name);
  }
}
setInterval(() => { tryMatch('ranked'); tryMatch('casual'); }, 2000);

function applyElo(m, hostWon) {
  if (m.done) return; m.done = true;
  if (!m.ranked) return;
  const A = m.a.p, B = m.b.p, K = 32;
  const ea = 1 / (1 + Math.pow(10, (B.rating - A.rating) / 400)), sa = hostWon ? 1 : 0;
  const da = K * (sa - ea), dbb = K * ((1 - sa) - (1 - ea));
  A.rating += da; B.rating += dbb; A.games++; B.games++; if (hostWon) A.wins++; else B.wins++;
  saveDB();
  for (const [c, p, d] of [[m.a, A, da], [m.b, B, dbb]]) if (!c.sock.destroyed) c.send({ t: 'rated', rating: Math.round(p.rating), delta: Math.round(d), games: p.games, wins: p.wins });
  console.log(`rated #${m.id}: ${A.name} ${Math.round(A.rating)} (${da.toFixed(1)}), ${B.name} ${Math.round(B.rating)} (${dbb.toFixed(1)})`);
}
function endMatchFor(c, leaving) {
  const m = c.match; if (!m) return;
  const o = m.a === c ? m.b : m.a;
  c.match = null;
  if (leaving && !m.done) { // a reported result wins; otherwise the leaver loses a ranked match
    const r = m.reports.a || m.reports.b;
    if (m.ranked) applyElo(m, r ? r === 'host' : m.b === c); else m.done = true;
  }
  if (o && o.match === m) { o.send({ t: 'oppLeft' }); o.match = null; }
}

function onMsg(c, m) {
  switch (m.t) {
    case 'hello':
      c.id = String(m.id || '').replace(/[^\w-]/g, '').slice(0, 48) || crypto.randomUUID();
      c.p = getPlayer(c.id, clean(m.name)); saveDB();
      c.send({ t: 'welcome', rating: Math.round(c.p.rating), games: c.p.games, wins: c.p.wins, online: clients.size });
      break;
    case 'queue': {
      if (!c.p || c.match) return;
      leaveQueue(c);
      const name = m.mode === 'ranked' ? 'ranked' : 'casual';
      c.q = name; c.qSize = name === 'ranked' ? 1 : Math.max(1, Math.min(4, m.size | 0 || 2)); c.qT = Date.now();
      queues[name].push(c); c.send({ t: 'queued', mode: name, waiting: queues[name].length });
      tryMatch(name); break;
    }
    case 'cancel': leaveQueue(c); c.send({ t: 'unqueued' }); break;
    case 'r': { const mt = c.match; if (!mt) return; const o = mt.a === c ? mt.b : mt.a; if (o && !o.sock.destroyed) o.send({ t: 'r', d: m.d }); break; }
    case 'result': {
      const mt = c.match; if (!mt || mt.done) return;
      mt.reports[mt.a === c ? 'a' : 'b'] = m.winner === 'host' ? 'host' : 'guest';
      const { a, b } = mt.reports;
      if (a && b) { if (a === b) applyElo(mt, a === 'host'); else { mt.done = true; for (const x of [mt.a, mt.b]) x.send({ t: 'rated', disputed: true }); } }
      break;
    }
    case 'leave': endMatchFor(c, true); break;
    case 'ping': c.send({ t: 'pong', ts: m.ts }); break;
  }
}
function onClose(c) { clients.delete(c); leaveQueue(c); endMatchFor(c, true); }

server.listen(PORT, () => console.log(`Voxel Volley server on http://localhost:${PORT}  (WebSocket on the same port)`));

