// Riverhold game server: serves the page and keeps game rooms in memory.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PAGE = path.join(__dirname, 'public', 'index.html');

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); return; }
  if (url === '/' || url === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(fs.readFileSync(PAGE));
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('Not found');
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 512 * 1024 });
const rooms = new Map(); // code -> { s, t, watchers:Set }
const listeners = new Set();
const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

function newCode() {
  for (;;) {
    let c = '';
    for (let i = 0; i < 5; i++) c += LETTERS[Math.floor(Math.random() * LETTERS.length)];
    if (!rooms.has(c)) return c;
  }
}
const valid = s => s && typeof s === 'object' && Array.isArray(s.players) && s.players.length <= 6 && typeof s.v === 'number';
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

function summary() {
  return [...rooms.entries()]
    .filter(([, r]) => r.s.phase === 'lobby' && Date.now() - r.t < 6 * 3600e3)
    .sort((a, b) => b[1].t - a[1].t).slice(0, 8)
    .map(([code, r]) => ({ code, layout: r.s.layout || 'classic', host: String((r.s.players[0] || {}).name || '').slice(0, 16), seats: r.s.players.length }));
}
function pushRooms() { const list = summary(); listeners.forEach(w => send(w, { t: 'rooms', list })); }
function broadcast(code, r) { const m = JSON.stringify({ t: 'state', code, s: r.s }); r.watchers.forEach(w => w.readyState === 1 && w.send(m)); }
function presence(code) {
  const r = rooms.get(code); if (!r) return;
  const uids = [...new Set([...r.watchers].map(w => w.uid).filter(Boolean))];
  const m = JSON.stringify({ t: 'presence', code, uids });
  r.watchers.forEach(w => w.readyState === 1 && w.send(m));
}
function unwatch(ws) { if (ws.room) { const code = ws.room; const r = rooms.get(code); if (r) r.watchers.delete(ws); ws.room = null; presence(code); } }
function watch(ws, code) {
  unwatch(ws);
  const r = rooms.get(code);
  if (!r) { send(ws, { t: 'missing', code }); return; }
  ws.room = code; r.watchers.add(ws); send(ws, { t: 'state', code, s: r.s });
  send(ws, { t: 'chathist', code, list: r.chat || [] }); presence(code);
}

wss.on('connection', ws => {
  ws.alive = true; ws.room = null;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', buf => {
    let m; try { m = JSON.parse(buf); } catch (e) { return; }
    if (m && typeof m.uid === 'string' && m.uid.length < 40) ws.uid = m.uid;
    const ack = o => send(ws, { t: 'ack', id: m.id, ...o });
    switch (m.t) {
      case 'rooms': listeners.add(ws); send(ws, { t: 'rooms', list: summary() }); break;
      case 'create': {
        if (rooms.size >= 2000) return ack({ ok: false, err: 'The server is full right now.' });
        if (!valid(m.s)) return ack({ ok: false, err: 'Bad room.' });
        const code = newCode(); m.s.v = 0;
        const r = { s: m.s, t: Date.now(), watchers: new Set() };
        rooms.set(code, r); watch(ws, code); ack({ ok: true, code, s: r.s }); pushRooms(); break;
      }
      case 'watch': watch(ws, String(m.code || '').toUpperCase()); break;
      case 'unwatch': unwatch(ws); break;
      case 'chat': {
        const r = rooms.get(ws.room); if (!r || ws.room !== m.code) return;
        const now = Date.now(); if (ws.lastChat && now - ws.lastChat < 400) return; ws.lastChat = now;
        const text = String(m.text || '').trim().slice(0, 200); if (!text) return;
        const msg = { uid: ws.uid || null, name: String(m.name || 'Guest').slice(0, 16), text, ts: now };
        r.chat = (r.chat || []).concat(msg).slice(-60);
        const out = JSON.stringify({ t: 'chat', code: ws.room, m: msg });
        r.watchers.forEach(w => w.readyState === 1 && w.send(out)); break;
      }
      case 'commit': {
        const r = rooms.get(m.code);
        if (!r) return ack({ ok: false, err: 'This room no longer exists.' });
        if (!valid(m.s)) return ack({ ok: false, err: 'That move was not valid.' });
        if (m.base !== r.s.v) return ack({ ok: false, s: r.s });
        m.s.v = r.s.v + 1; r.s = m.s; r.t = Date.now();
        ack({ ok: true }); broadcast(m.code, r); pushRooms(); break;
      }
    }
  });
  ws.on('close', () => { unwatch(ws); listeners.delete(ws); });
});

setInterval(() => {
  wss.clients.forEach(w => { if (!w.alive) return w.terminate(); w.alive = false; w.ping(); });
  for (const [c, r] of rooms) if (!r.watchers.size && Date.now() - r.t > 24 * 3600e3) rooms.delete(c);
}, 30000);

server.listen(PORT, () => console.log('Riverhold listening on ' + PORT));
