
const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT || 3000);
const ROOT = __dirname;
const rooms = new Map();
const EMPTY_SHARED = () => ({ resolvedEvents: [], reportedEvents: [], ghostHp: {} });

const server = http.createServer((req, res) => {
  const pathname = new URL(req.url, `http://${req.headers.host || 'localhost'}`).pathname;
  if (pathname === '/health') {
    res.writeHead(200, {'content-type':'text/plain; charset=utf-8'});
    return res.end('ok');
  }
  if (pathname !== '/' && pathname !== '/index.html') {
    res.writeHead(404);
    return res.end('Not found');
  }
  fs.readFile(path.join(ROOT, 'index.html'), (err, data) => {
    if (err) {
      res.writeHead(500);
      return res.end('Game file missing');
    }
    res.writeHead(200, {'content-type':'text/html; charset=utf-8', 'cache-control':'no-cache'});
    res.end(data);
  });
});

const wss = new WebSocket.Server({ server, path: '/ws', maxPayload: 2048 });

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function broadcast(room, data, except) {
  for (const client of room.values()) if (client !== except) send(client, data);
}

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }

    if (msg.type === 'join') {
      const roomCode = String(msg.room || '').toUpperCase();
      const id = String(msg.id || '');
      if (!/^[A-Z0-9-]{4,6}$/.test(roomCode) || !/^p_[a-z0-9]{4,12}$/i.test(id)) return ws.close(1008, 'Invalid room or peer');
      if (ws.roomCode) return;

      let room = rooms.get(roomCode);
      if (!room) {
        room = new Map();
        room.shared = EMPTY_SHARED();
        rooms.set(roomCode, room);
      }
      if (room.size >= 8) {
        send(ws, {type:'error', message:'房间人数已满（最多8人）'});
        return ws.close(1013, 'Room full');
      }

      ws.roomCode = roomCode;
      ws.peerId = id;
      room.set(id, ws);

      for (const [peerId, peerWs] of room) {
        if (peerWs !== ws && peerWs.lastState) send(ws, {type:'peer', ...peerWs.lastState, id:peerId});
      }
      send(ws, { type: 'shared-progress', data: room.shared });
      broadcast(room, {type:'peer-joined', id}, ws);
      return;
    }

    if (msg.type === 'shared-progress' && ws.roomCode) {
      const room = rooms.get(ws.roomCode);
      if (!room) return;
      const data = msg.data || {};
      const validIds = arr => Array.isArray(arr)
        ? [...new Set(arr.filter(v => typeof v === 'string' && /^[a-z0-9_]{2,16}$/i.test(v)))].slice(0, 64)
        : [];

      room.shared.resolvedEvents = [...new Set([...room.shared.resolvedEvents, ...validIds(data.resolvedEvents)])];
      room.shared.reportedEvents = [...new Set([...room.shared.reportedEvents, ...validIds(data.reportedEvents)])];

      if (data.ghostHp && typeof data.ghostHp === 'object' && !Array.isArray(data.ghostHp)) {
        for (const [id, hp] of Object.entries(data.ghostHp)) {
          if (/^(ev|gv)\d{1,3}$/.test(id) && Number.isFinite(Number(hp))) {
            const incoming = Math.max(0, Math.min(1000000, Number(hp)));
            room.shared.ghostHp[id] = Number.isFinite(room.shared.ghostHp[id])
              ? Math.min(room.shared.ghostHp[id], incoming)
              : incoming;
          }
        }
      }

      broadcast(room, { type: 'shared-progress', data: room.shared });
      return;
    }

    if (msg.type === 'state' && ws.roomCode && msg.id === ws.peerId) {
      const x = Number(msg.x), z = Number(msg.z), yaw = Number(msg.yaw);
      if (![x,z,yaw].every(Number.isFinite) || Math.abs(x)>1000 || Math.abs(z)>1000) return;
      const state = {x, z, yaw, world:String(msg.world || 'human').slice(0,24)};
      ws.lastState = state;
      const room = rooms.get(ws.roomCode);
      if (room) broadcast(room, {type:'peer', id:ws.peerId, ...state}, ws);
    }
  });

  ws.on('close', () => {
    if (!ws.roomCode) return;
    const room = rooms.get(ws.roomCode);
    if (room) {
      room.delete(ws.peerId);
      broadcast(room, {type:'peer-left', id:ws.peerId});
      if (!room.size) rooms.delete(ws.roomCode);
    }
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));
server.listen(PORT, '0.0.0.0', () => console.log(`Game server listening on ${PORT}`));
