// เซิร์ฟเวอร์เล็ก ๆ: เสิร์ฟไฟล์เว็บ + รีเลย์ห้อง WebSocket (เจ้าของห้องเป็นคนคำนวณเกม)
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PUB = path.join(__dirname, 'public');
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.ico': 'image/x-icon', '.json': 'application/json', '.svg': 'image/svg+xml' };
const PORT = process.env.PORT || 3000;

const srv = http.createServer((q, s) => {
  let u = decodeURIComponent((q.url || '/').split('?')[0]);
  if (u === '/') u = '/index.html';
  const f = path.normalize(path.join(PUB, u));
  if (!f.startsWith(PUB)) { s.writeHead(403); return s.end(); }
  fs.readFile(f, (e, d) => {
    if (e) { s.writeHead(404); return s.end('Not found'); }
    s.writeHead(200, { 'Content-Type': MIME[path.extname(f)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    s.end(d);
  });
});

const wss = new WebSocketServer({ server: srv, path: '/ws', maxPayload: 16384 });
const rooms = new Map();
let nid = 1;
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const bc = (r, from, o) => { const s = JSON.stringify(o); for (const c of r) if (c !== from && c.readyState === 1) c.send(s); };

wss.on('connection', ws => {
  ws.id = 'p' + (nid++).toString(36) + Math.random().toString(36).slice(2, 5);
  ws.room = null; ws.pres = {}; ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.t === 'j' && !ws.room) {
      const n = String(m.r || '');
      if (!/^[a-z0-9][a-z0-9_.-]{0,47}$/.test(n)) return ws.close();
      let r = rooms.get(n); if (!r) { r = new Set(); rooms.set(n, r); }
      if (r.size >= 24) return ws.close();
      ws.room = n;
      const ps = {}; for (const c of r) ps[c.id] = c.pres;
      r.add(ws);
      send(ws, { t: 'h', id: ws.id, ps });
      bc(r, ws, { t: 'j', id: ws.id, p: {} });
    } else if (ws.room) {
      const r = rooms.get(ws.room); if (!r) return;
      if (m.t === 'p' && m.p && typeof m.p === 'object') { Object.assign(ws.pres, m.p); bc(r, ws, { t: 'p', id: ws.id, p: m.p }); }
      else if (m.t === 'e' && typeof m.k === 'string') bc(r, ws, { t: 'e', id: ws.id, k: m.k, d: m.d });
    }
  });
  ws.on('close', () => {
    if (!ws.room) return;
    const r = rooms.get(ws.room); if (!r) return;
    r.delete(ws);
    if (!r.size) rooms.delete(ws.room); else bc(r, ws, { t: 'l', id: ws.id });
  });
});

setInterval(() => {
  for (const c of wss.clients) { if (!c.alive) { c.terminate(); continue; } c.alive = false; c.ping(); }
}, 30000);

srv.listen(PORT, () => console.log('สมรภูมิหิมะ รันที่ http://localhost:' + PORT));
