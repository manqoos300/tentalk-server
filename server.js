const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3000;
const INDEX_PATH = path.join(__dirname, 'index.html');
const rooms = new Map();

function getRoom(code) {
  let room = rooms.get(code);
  if (!room) {
    room = { clients: new Set(), floorHolderId: null, lastFloorTime: 0 };
    rooms.set(code, room);
  }
  return room;
}

function getPeersList(room) {
  return Array.from(room.clients).map((c) => ({
    id: c.id,
    name: c.name,
    talking: c.talking,
  }));
}

function sendJson(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function broadcastJson(room, obj, excludeClient = null) {
  const payload = JSON.stringify(obj);
  for (const c of room.clients) {
    if (c !== excludeClient && c.ws.readyState === WebSocket.OPEN) c.ws.send(payload);
  }
}

function broadcastPeers(room) {
  broadcastJson(room, { type: 'peers', peers: getPeersList(room) });
}

function releaseFloor(room, client) {
  if (client.talking || room.floorHolderId === client.id) {
    client.talking = false;
    if (room.floorHolderId === client.id) {
      room.floorHolderId = null;
      room.lastFloorTime = 0;
    }
    broadcastJson(room, { type: 'talk_stop', fromId: client.id, fromName: client.name }, client);
    broadcastPeers(room);
  }
}

const server = http.createServer((req, res) => {
  const reqUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (reqUrl.pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  fs.readFile(INDEX_PATH, (err, data) => {
    if (err) {
      res.writeHead(200, { 'Content-Type': 'text/plain' });
      res.end('TenTalk server is running');
      return;
    }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const reqUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (reqUrl.pathname === '/ws' || reqUrl.pathname === '/') {
    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit('connection', ws, req, reqUrl);
    });
  } else {
    socket.destroy();
  }
});

wss.on('connection', (ws, _req, reqUrl) => {
  const roomCode = (reqUrl.searchParams.get('room') || '123456').trim().toUpperCase();
  const name = (reqUrl.searchParams.get('name') || 'User').trim().slice(0, 24);
  const id = (reqUrl.searchParams.get('id') || Math.random().toString(36).slice(2, 10)).trim();

  const room = getRoom(roomCode);
  const client = { ws, id, name, roomCode, talking: false, alive: true };
  room.clients.add(client);

  sendJson(ws, { type: 'welcome', id, room: roomCode, peers: getPeersList(room) });
  broadcastPeers(room);

  ws.on('pong', () => { client.alive = true; });

  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      if (room.floorHolderId === client.id) room.lastFloorTime = Date.now();
      for (const peer of room.clients) {
        if (peer !== client && peer.ws.readyState === WebSocket.OPEN) {
          peer.ws.send(data, { binary: true });
        }
      }
      return;
    }

    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }

    if (msg.type === 'ping') {
      sendJson(ws, { type: 'pong' });
      return;
    }

    if (msg.type === 'talk_start') {
      const now = Date.now();
      if (room.floorHolderId && room.floorHolderId !== client.id && now - room.lastFloorTime > 10000) {
        const stale = Array.from(room.clients).find((c) => c.id === room.floorHolderId);
        if (stale) releaseFloor(room, stale);
        else room.floorHolderId = null;
      }
      if (room.floorHolderId && room.floorHolderId !== client.id) {
        const holder = Array.from(room.clients).find((c) => c.id === room.floorHolderId);
        sendJson(ws, {
          type: 'floor_busy',
          holderId: holder ? holder.id : room.floorHolderId,
          holderName: holder ? holder.name : 'Friend',
        });
        return;
      }
      client.talking = true;
      room.floorHolderId = client.id;
      room.lastFloorTime = now;
      broadcastJson(room, { type: 'talk_start', fromId: client.id, fromName: client.name }, client);
      broadcastPeers(room);
    } else if (msg.type === 'talk_stop') {
      releaseFloor(room, client);
    }
  });

  ws.on('close', () => {
    releaseFloor(room, client);
    room.clients.delete(client);
    if (room.clients.size === 0) rooms.delete(roomCode);
    else broadcastPeers(room);
  });

  ws.on('error', () => {});
});

const interval = setInterval(() => {
  for (const room of rooms.values()) {
    for (const c of room.clients) {
      if (!c.alive) { c.ws.terminate(); continue; }
      c.alive = false;
      if (c.ws.readyState === WebSocket.OPEN) c.ws.ping();
    }
  }
}, 25000);

server.on('close', () => clearInterval(interval));
server.listen(PORT, '0.0.0.0', () => {
  console.log(`TenTalk server listening on port ${PORT}`);
});
