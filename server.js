// Estático + WebSocket (/ws). Una sala. Roles: host (app WPF), sharer (página /host), player.
// Seguridad: host y sharer deben autenticarse con HOST_KEY (primer mensaje {type:'auth',key}).
// Sin HOST_KEY (solo desarrollo local) se acepta únicamente loopback sin cabeceras de proxy.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const PUB = path.join(__dirname, 'public');
const HOST_KEY = process.env.HOST_KEY || '';
const CODE = (process.env.ROOM || Array.from({ length: 4 }, () => 'ABCDEFGHJKLMNPQRSTUVWXYZ'[Math.random() * 24 | 0]).join('')).toUpperCase();
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css' };

const isLocal = req => ['127.0.0.1', '::1', '::ffff:127.0.0.1'].includes(req.socket.remoteAddress)
  && !req.headers['x-forwarded-for'] && !req.headers['cf-connecting-ip'];
const authorized = (req, key) => {
  if (!HOST_KEY) return isLocal(req);
  const a = Buffer.from(String(key || '')), b = Buffer.from(HOST_KEY);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
};

const server = http.createServer((req, res) => {
  let u = req.url.split('?')[0];
  if (u === '/' || u === '/host' || u === '/host/') u = '/index.html';
  const f = path.join(PUB, path.normalize(u));
  if (!f.startsWith(PUB) || !fs.existsSync(f) || fs.statSync(f).isDirectory()) { res.writeHead(404); return res.end('404'); }
  res.writeHead(200, { 'Content-Type': MIME[path.extname(f)] || 'application/octet-stream', 'Cache-Control': 'no-store' });
  fs.createReadStream(f).pipe(res);
});

let host = null, sharer = null, sharing = false, nextId = 1;
const players = new Map(); // id -> { ws, slot, name }
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
const broadcast = o => players.forEach(p => send(p.ws, o));
const INPUT = /^UI\.[A-Za-z+\-]{1,12}$/;

function startHost(ws) {
  if (host && host !== ws) host.close();
  host = ws;
  send(ws, { type: 'room', code: CODE });
  players.forEach(p => send(ws, { type: 'join', slot: p.slot, name: p.name }));
  broadcast({ type: 'host', online: true });
  send(sharer, { type: 'host', online: true });
  ws.on('close', () => {
    if (host !== ws) return;
    host = null; broadcast({ type: 'host', online: false }); send(sharer, { type: 'host', online: false });
  });
}

function startSharer(ws) {
  if (sharer && sharer !== ws) sharer.close();
  sharer = ws; sharing = false;
  send(ws, { type: 'room', code: CODE });
  send(ws, { type: 'host', online: !!host });
  send(ws, { type: 'peers', list: [...players].map(([id, p]) => ({ id, slot: p.slot, name: p.name })) });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'signal') send(players.get(m.to)?.ws, { type: 'signal', data: m.data });
    else if (m.type === 'sharing') { sharing = !!m.active; broadcast({ type: 'sharing', active: sharing }); }
  });
  ws.on('close', () => { if (sharer === ws) { sharer = null; sharing = false; broadcast({ type: 'sharing', active: false }); } });
}

function startPlayer(ws) {
  let id = null;
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'ping') return send(ws, { type: 'pong', t: m.t });
    if (m.type === 'join' && id === null) {
      if (String(m.room || '').toUpperCase() !== CODE) return send(ws, { type: 'error', msg: 'Código de sala incorrecto' });
      const used = new Set([...players.values()].map(p => p.slot));
      const slot = [1, 2, 3, 4].find(s => !used.has(s));
      if (!slot) return send(ws, { type: 'error', msg: 'Sala llena (4 jugadores)' });
      id = nextId++;
      const name = String(m.name || `Jugador ${slot}`).slice(0, 20);
      players.set(id, { ws, slot, name });
      send(ws, { type: 'joined', id, slot, hostOnline: !!host, sharing });
      send(host, { type: 'join', slot, name });
      send(sharer, { type: 'peer', id, slot, name, joined: true });
      return;
    }
    if (id === null) return;
    const p = players.get(id);
    if (m.type === 'state' && m.s && typeof m.s === 'object') {
      // Estado completo de entradas (solo las activas). {} = todo suelto.
      const s = {};
      for (const [k, v] of Object.entries(m.s).slice(0, 40))
        if (INPUT.test(k) && typeof v === 'number' && isFinite(v)) s[k] = Math.max(0, Math.min(1, v));
      send(host, { type: 'state', slot: p.slot, s });
    } else if (m.type === 'signal') send(sharer, { type: 'signal', from: id, data: m.data });
  });
  ws.on('close', () => {
    if (id === null) return;
    const p = players.get(id); players.delete(id);
    send(host, { type: 'leave', slot: p.slot });
    send(sharer, { type: 'peer', id, joined: false });
  });
}

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 8192 });
wss.on('connection', (ws, req) => {
  req.socket.setNoDelay(true);
  ws.isAlive = true; ws.on('pong', () => { ws.isAlive = true; });
  const role = new URL(req.url, 'http://x').searchParams.get('role') || 'player';
  if (role === 'host' || role === 'sharer') {
    const t = setTimeout(() => ws.close(4403, 'auth'), 5000);
    ws.once('message', raw => {
      clearTimeout(t);
      let m; try { m = JSON.parse(raw); } catch { return ws.close(4400); }
      if (m.type !== 'auth' || !authorized(req, m.key)) return ws.close(4403, 'auth');
      role === 'host' ? startHost(ws) : startSharer(ws);
    });
    return;
  }
  startPlayer(ws);
});
// Keepalive (Render corta conexiones inactivas)
setInterval(() => wss.clients.forEach(c => { if (c.isAlive === false) return c.terminate(); c.isAlive = false; c.ping(); }), 25000);

server.listen(PORT, () => {
  console.log(`\nSala: ${CODE}\nAnfitrión: http://localhost:${PORT}/host\nJugadores: http://localhost:${PORT}/?room=${CODE}`);
  if (!HOST_KEY) console.log('AVISO: sin HOST_KEY solo se acepta anfitrión local. En Render define HOST_KEY.\n');
});
