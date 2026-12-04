// WebVoice Relay: liefert die Website aus und leitet Sprache nach Entfernung weiter.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const SECRET = process.env.SECRET;
const PORT = process.env.PORT || 3000;
if (!SECRET) { console.error('Umgebungsvariable SECRET fehlt!'); process.exit(1); }

const html = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));
let range = 48;
const players = new Map();   // uuid -> {name, w, x, y, z}
const tokens = new Map();    // token -> uuid
const voice = new Map();     // uuid -> websocket
let pluginWs = null;

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/' || url === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(html);
  }
  if (url === '/health') { res.writeHead(200); return res.end('ok'); }
  res.writeHead(404); res.end('Not found');
});

const pluginWss = new WebSocketServer({ noServer: true, maxPayload: 1 << 20 });
const voiceWss = new WebSocketServer({ noServer: true, maxPayload: 8192 });

server.on('upgrade', (req, socket, head) => {
  const u = new URL(req.url, 'http://x');
  if (u.pathname === '/plugin') {
    if (u.searchParams.get('secret') !== SECRET) { socket.destroy(); return; }
    pluginWss.handleUpgrade(req, socket, head, ws => onPlugin(ws));
  } else if (u.pathname === '/voice') {
    const t = u.searchParams.get('t');
    voiceWss.handleUpgrade(req, socket, head, ws => onVoice(ws, t));
  } else socket.destroy();
});

function broadcastRoster() {
  const list = [...voice.keys()].map(id => ({ id, name: (players.get(id) || {}).name || '?' }));
  const msg = JSON.stringify({ t: 'roster', players: list });
  for (const ws of voice.values()) if (ws.readyState === 1) ws.send(msg);
}

function onPlugin(ws) {
  if (pluginWs && pluginWs !== ws) pluginWs.close();
  pluginWs = ws;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  console.log('Plugin verbunden');
  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    let m; try { m = JSON.parse(data.toString()); } catch { return; }
    if (m.t === 'hello') { range = Math.max(4, +m.range || 48); }
    else if (m.t === 'token') { if (m.token && m.id) tokens.set(m.token, m.id); }
    else if (m.t === 'pos') {
      const seen = new Set();
      for (const p of m.players || []) {
        seen.add(p.id);
        players.set(p.id, { name: p.name, w: p.w, x: p.x, y: p.y, z: p.z });
      }
      let changed = false;
      for (const id of [...players.keys()]) {
        if (!seen.has(id)) {
          players.delete(id);
          for (const [t, pid] of tokens) if (pid === id) tokens.delete(t);
          const v = voice.get(id);
          if (v) { voice.delete(id); v.close(4003, 'offline'); changed = true; }
        }
      }
      if (changed) broadcastRoster();
    }
  });
  ws.on('close', () => { if (pluginWs === ws) { pluginWs = null; console.log('Plugin getrennt'); } });
}

function onVoice(ws, token) {
  const id = tokens.get(token);
  const me = id && players.get(id);
  if (!me) { ws.close(4001, 'Token ungueltig'); return; }
  const old = voice.get(id);
  if (old && old !== ws) old.close(4002, 'neue Verbindung');
  voice.set(id, ws);
  ws.pid = id;
  ws.uuidBuf = Buffer.from(id.replace(/-/g, ''), 'hex');
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.send(JSON.stringify({ t: 'ready', id, name: me.name }));
  broadcastRoster();

  ws.on('message', (data, isBinary) => {
    if (!isBinary || data.length < 2 || data.length > 4096) return;
    const s = players.get(id);
    if (!s) return;
    for (const [oid, ows] of voice) {
      if (oid === id || ows.readyState !== 1) continue;
      const o = players.get(oid);
      if (!o || o.w !== s.w) continue;
      const d = Math.hypot(o.x - s.x, o.y - s.y, o.z - s.z);
      if (d > range) continue;
      const near = range * 0.25;
      const vol = d <= near ? 1 : 1 - (d - near) / (range - near);
      const v = Math.round(Math.max(0, Math.min(1, vol)) * 255);
      if (v === 0) continue;
      const out = Buffer.alloc(18 + data.length);
      out[0] = 1;
      ws.uuidBuf.copy(out, 1);
      out[17] = v;
      data.copy(out, 18);
      ows.send(out);
    }
  });
  ws.on('close', () => {
    if (voice.get(id) === ws) { voice.delete(id); broadcastRoster(); }
  });
}

// Verbindungen am Leben halten / tote entfernen
setInterval(() => {
  for (const ws of [...voice.values(), ...(pluginWs ? [pluginWs] : [])]) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, () => console.log('WebVoice Relay laeuft auf Port ' + PORT));
