const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = +process.env.MAX_PLAYERS || 20;
const page = fs.readFileSync(path.join(__dirname, 'index.html'));

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') return res.end('ok');
  if (url !== '/' && url !== '/index.html') { res.statusCode = 404; return res.end('not found'); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  res.end(page);
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 256 * 1024, perMessageDeflate: true });
const peers = new Map(); // ws -> { peer, presence }
let seq = 0;

function send(ws, msg) {
  if (ws.readyState !== 1) return;
  if (ws.bufferedAmount > 4e6) return ws.terminate(); // клиент не успевает принимать
  ws.send(msg);
}
function broadcast(obj, except) {
  const msg = JSON.stringify(obj);
  for (const ws of peers.keys()) if (ws !== except) send(ws, msg);
}

wss.on('connection', ws => {
  ws.on('error', () => {});
  if (peers.size >= MAX_PLAYERS) return ws.close(1013, 'full');
  // id растёт по времени: игра делает хостом игрока с наименьшим id
  const id = Date.now().toString(36) + (seq++ % 1296).toString(36).padStart(2, '0') + crypto.randomBytes(3).toString('hex');
  const me = { peer: id, presence: {} };
  send(ws, JSON.stringify({ t: 'welcome', id, peers: [...peers.values()] }));
  peers.set(ws, me);
  broadcast({ t: 'join', peer: id }, ws);
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || m.t !== 'p' || !m.d || typeof m.d !== 'object' || Array.isArray(m.d)) return;
    Object.assign(me.presence, m.d);
    broadcast({ t: 'p', peer: id, d: m.d }, ws);
  });

  ws.on('close', () => {
    if (peers.delete(ws)) broadcast({ t: 'leave', peer: id });
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, '0.0.0.0', () => console.log('CUBEE.IO server on port ' + PORT));
