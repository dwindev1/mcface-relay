// MC FaceTime WebSocket Oda Kodu Relay Sunucusu (Node.js + ws)
// Kurulum: npm install && npm start
// Varsayilan port: process.env.PORT || 3000

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const TYPE_PING = 0x04;
const TYPE_STATUS = 0x11;
const MAX_PACKET_SIZE = 512 * 1024;
const ROOM_REGEX = /^[a-zA-Z0-9_-]{1,32}$/;

// roomCode -> Set<WebSocket> (en fazla 2 kisi)
const rooms = new Map();

function makeFrame(type, payloadBuf) {
  const frame = Buffer.allocUnsafe(5 + payloadBuf.length);
  frame.writeUInt8(type, 0);
  frame.writeUInt32BE(payloadBuf.length, 1);
  if (payloadBuf.length > 0) {
    payloadBuf.copy(frame, 5);
  }
  return frame;
}

function sendStatus(ws, code) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(makeFrame(TYPE_STATUS, Buffer.from(code, 'utf8')), { binary: true });
  }
}

function removeFromRoom(ws) {
  const room = ws._mcfaceRoom;
  if (!room) return;
  ws._mcfaceRoom = null;

  const peers = rooms.get(room);
  if (!peers) return;
  peers.delete(ws);

  if (peers.size === 0) {
    rooms.delete(room);
    console.log(`Oda kapandi: ${room}`);
  } else {
    for (const peer of peers) {
      sendStatus(peer, 'PEER_LEFT');
    }
    console.log(`Oda ${room}: ${peers.size}/2 kisi kaldi`);
  }
}

// HTTP health-check endpoint (Render / tarayici uyanma testi icin)
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(`MC FaceTime WebSocket Relay OK | Aktif oda: ${rooms.size}\n`);
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PACKET_SIZE + 64,
});

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws._mcfaceRoom = null;

  let roomCode = '';
  try {
    const parsedUrl = new URL(req.url || '/', 'http://localhost');
    roomCode = (parsedUrl.searchParams.get('room') || '').trim();
  } catch {
    roomCode = '';
  }

  if (!ROOM_REGEX.test(roomCode)) {
    sendStatus(ws, 'BAD_ROOM');
    ws.close(1008, 'Gecersiz oda kodu');
    return;
  }

  let peers = rooms.get(roomCode);
  if (!peers) {
    peers = new Set();
    rooms.set(roomCode, peers);
  }

  if (peers.size >= 2) {
    sendStatus(ws, 'ROOM_FULL');
    ws.close(1008, 'Oda dolu');
    return;
  }

  peers.add(ws);
  ws._mcfaceRoom = roomCode;
  console.log(`Oda ${roomCode}: ${peers.size}/2 kisi bagli`);

  if (peers.size === 1) {
    sendStatus(ws, 'WAITING');
  } else {
    for (const peer of peers) {
      sendStatus(peer, 'MATCHED');
    }
  }

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (data, isBinary) => {
    if (!isBinary) return;
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (buf.length < 5) return;

    const type = buf.readUInt8(0);
    const len = buf.readUInt32BE(1);
    if (len < 0 || len > MAX_PACKET_SIZE || buf.length !== 5 + len) return;

    // Ping paketi sunucuyu uyanik tutar, karsiya yayinlanmaz
    if (type === TYPE_PING) return;

    const roomPeers = rooms.get(ws._mcfaceRoom);
    if (!roomPeers) return;

    for (const peer of roomPeers) {
      if (peer !== ws && peer.readyState === WebSocket.OPEN) {
        peer.send(buf, { binary: true });
      }
    }
  });

  ws.on('close', () => removeFromRoom(ws));
  ws.on('error', () => removeFromRoom(ws));
});

// Olu baglantilari temizle (25 sn heartbeat)
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      removeFromRoom(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, '0.0.0.0', () => {
  console.log(`MC FaceTime WebSocket Relay aktif: 0.0.0.0:${PORT}`);
});
