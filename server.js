'use strict';
/**
 * DroneMeta Game - WebSocket oda sunucusu
 *  - Odalar bölüm bazlıdır (en fazla 8 GERÇEK oyuncu). BOT YOK: lobi dolunca ya da süre bitince mevcut oyuncularla başlar.
 *  - Oda sahibi (host) botları simüle eder ve durumlarını gönderir; host ayrılırsa sıradaki oyuncu host olur.
 *  - Sunucu yalnızca konum/rotasyon/hız/skor/durum röle eder (hafif); küre/hedef "claim"lerinde ilk gelen kazanır.
 *  - Bellek: oda başına birkaç KB. Render ücretsiz 512 MB için fazlasıyla yeterli.
 */
const http = require('http');
const { WebSocketServer } = require('ws');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT, 10) || 8080;
const MAX_PLAYERS = 8;
const LOBBY_WAIT_MS = parseInt(process.env.LOBBY_WAIT_MS, 10) || 20000;
const START_DELAY_MS = 3500;
const SNAP_INTERVAL_MS = 100;
const MAX_ROOMS = parseInt(process.env.MAX_ROOMS, 10) || 80;
const MAX_CLIENTS = parseInt(process.env.MAX_CLIENTS, 10) || 300;
const MAX_MSG_PER_SEC = 60;
const ROOM_MAX_AGE_MS = 20 * 60 * 1000;

const rooms = new Map();
let nextPlayerId = 1;
const startedAt = Date.now();

// ------------------------------------------------------------------ yardımcılar
function send(ws, obj) {
  if (ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (_) { /* yoksay */ }
  }
}
function broadcast(room, obj) {
  const data = JSON.stringify(obj);
  for (const c of room.players.values()) if (c.ws.readyState === 1) { try { c.ws.send(data); } catch (_) {} }
}
function num(x, def = 0) { return (typeof x === 'number' && Number.isFinite(x)) ? x : def; }
function arr(a, n) {
  if (!Array.isArray(a) || a.length < n) return null;
  const out = [];
  for (let i = 0; i < n; i++) out.push(num(a[i]));
  return out;
}
function cleanName(s) {
  const t = String(s || 'Pilot').replace(/[^\p{L}\p{N} _-]/gu, '').trim().slice(0, 16);
  return t || 'Pilot';
}
function playerList(room) {
  return [...room.players.values()].map(c => ({ id: c.id, name: c.name }));
}

// ------------------------------------------------------------------ odalar
function findOrCreateRoom(level) {
  for (const r of rooms.values()) {
    if (r.level === level && r.state === 'lobby' && r.players.size < MAX_PLAYERS) return r;
  }
  if (rooms.size >= MAX_ROOMS) return null;
  const room = {
    id: crypto.randomBytes(2).toString('hex'),
    level,
    seed: crypto.randomInt(1, 2147483647),
    state: 'lobby',
    players: new Map(),
    entities: new Map(),   // entityId -> state
    claimed: new Set(),
    host: null,
    createdAt: Date.now(),
    lobbyDeadline: Date.now() + LOBBY_WAIT_MS,
    timer: null,
    dirty: false
  };
  room.timer = setTimeout(() => startRoom(room), LOBBY_WAIT_MS);
  rooms.set(room.id, room);
  return room;
}

function lobbyMsg(room) {
  return { t: 'lobby', players: playerList(room), leftMs: Math.max(0, room.lobbyDeadline - Date.now()), max: MAX_PLAYERS };
}

function startRoom(room) {
  if (room.state !== 'lobby') return;
  clearTimeout(room.timer);
  room.timer = null;
  if (room.players.size === 0) { rooms.delete(room.id); return; }
  room.state = 'playing';
  room.startedAt = Date.now();
  room.host = [...room.players.keys()][0];
  const FILL_TO = 6;   // odayı bu sayıya kadar yapay zeka pilotlarla doldur; gerçek oyuncu geldikçe bot sayısı azalır
  const bots = Math.max(0, FILL_TO - room.players.size);
  broadcast(room, {
    t: 'start', seed: room.seed, host: room.host, bots,
    inMs: START_DELAY_MS, players: playerList(room)
  });
}

function removeClient(client) {
  const room = client.room;
  if (!room) return;
  client.room = null;
  room.players.delete(client.id);
  for (const [id, e] of room.entities) if (e.owner === client.id) room.entities.delete(id);

  if (room.players.size === 0) {
    clearTimeout(room.timer);
    rooms.delete(room.id);
    return;
  }
  if (room.state === 'lobby') {
    broadcast(room, lobbyMsg(room));
  } else {
    broadcast(room, { t: 'left', id: client.id });
    if (room.host === client.id) {
      room.host = [...room.players.keys()][0];
      broadcast(room, { t: 'host', host: room.host });
    }
  }
}

// ------------------------------------------------------------------ mesajlar
function validEntityOwner(client, room, id) {
  if (id === client.id) return true;
  return client.id === room.host && /^b[1-4]$/.test(id);
}

function handle(client, msg) {
  switch (msg.t) {
    case 'ping':
      send(client.ws, { t: 'pong' });
      return;

    case 'join': {
      if (client.room) return;
      const level = Math.max(1, Math.min(5, parseInt(msg.level, 10) || 1));
      const room = findOrCreateRoom(level);
      if (!room) { send(client.ws, { t: 'error', msg: 'server_full' }); return; }
      client.name = cleanName(msg.name);
      client.room = room;
      room.players.set(client.id, client);
      send(client.ws, {
        t: 'joined', id: client.id, room: room.id, host: room.players.keys().next().value,
        seed: room.seed, level: room.level, max: MAX_PLAYERS,
        waitMs: Math.max(0, room.lobbyDeadline - Date.now()), players: playerList(room)
      });
      broadcast(room, lobbyMsg(room));
      if (room.players.size >= MAX_PLAYERS) startRoom(room);
      return;
    }

    case 'state': {
      const room = client.room;
      if (!room || room.state !== 'playing' || !Array.isArray(msg.e)) return;
      for (const e of msg.e.slice(0, 5)) {
        if (!e || typeof e.id !== 'string' || !validEntityOwner(client, room, e.id)) continue;
        const p = arr(e.p, 3), r = arr(e.r, 4), v = arr(e.v, 3);
        if (!p || !r || !v) continue;
        room.entities.set(e.id, {
          id: e.id, owner: client.id, p, r, v,
          pr: Math.max(0, Math.min(10000, parseInt(e.pr, 10) || 0)),
          sc: num(e.sc), fin: e.fin ? 1 : 0, ft: num(e.ft, -1)
        });
      }
      room.dirty = true;
      return;
    }

    case 'claim': {
      const room = client.room;
      if (!room || room.state !== 'playing') return;
      const by = String(msg.by || '');
      const key = parseInt(msg.key, 10);
      if (!validEntityOwner(client, room, by) || !Number.isInteger(key) || key < 0 || key > 1000000) return;
      if (room.claimed.has(key)) return;           // ilk gelen kazanır
      room.claimed.add(key);
      broadcast(room, { t: 'claimed', by, key });
      return;
    }

    case 'leave':
      removeClient(client);
      return;

    default:
      return;
  }
}

// ------------------------------------------------------------------ HTTP + WS
const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/healthz') {
    let players = 0;
    for (const r of rooms.values()) players += r.players.size;
    const body = JSON.stringify({
      ok: true, rooms: rooms.size, players,
      uptimeSec: Math.round((Date.now() - startedAt) / 1000),
      rssMB: Math.round(process.memoryUsage().rss / 1048576)
    });
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(body);
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('DroneMeta Game server calisiyor.\n');
});

const wss = new WebSocketServer({ server, maxPayload: 8192, perMessageDeflate: false });

wss.on('connection', (ws) => {
  if (wss.clients.size > MAX_CLIENTS) { ws.close(1013, 'busy'); return; }
  const client = { id: 'p' + (nextPlayerId++), ws, name: 'Pilot', room: null, count: 0, windowStart: Date.now() };
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (data) => {
    ws.isAlive = true;
    const now = Date.now();
    if (now - client.windowStart > 1000) { client.windowStart = now; client.count = 0; }
    if (++client.count > MAX_MSG_PER_SEC) return;       // flood koruması
    let msg;
    try { msg = JSON.parse(data.toString()); } catch (_) { return; }
    if (!msg || typeof msg.t !== 'string') return;
    try { handle(client, msg); } catch (e) { console.error('handler error', e.message); }
  });
  ws.on('close', () => removeClient(client));
  ws.on('error', () => removeClient(client));
});

// Snapshot yayını (yalnızca değişen odalar)
setInterval(() => {
  for (const room of rooms.values()) {
    if (room.state !== 'playing' || !room.dirty) continue;
    room.dirty = false;
    for (const c of room.players.values()) {
      const list = [];
      for (const e of room.entities.values()) {
        if (e.owner === c.id) continue;
        list.push({ id: e.id, p: e.p, r: e.r, v: e.v, pr: e.pr, sc: e.sc, fin: e.fin, ft: e.ft });
      }
      if (list.length) send(c.ws, { t: 'snap', e: list });
    }
  }
}, SNAP_INTERVAL_MS);

// Lobi sayacı + eski oda temizliği
setInterval(() => {
  const now = Date.now();
  for (const room of rooms.values()) {
    if (room.state === 'lobby') broadcast(room, lobbyMsg(room));
    if (now - room.createdAt > ROOM_MAX_AGE_MS) {
      for (const c of room.players.values()) { try { c.ws.close(1000, 'room_expired'); } catch (_) {} }
      clearTimeout(room.timer);
      rooms.delete(room.id);
    }
  }
}, 1000);

// Ölü bağlantı tespiti
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  }
}, 15000);

server.listen(PORT, () => console.log('DroneMeta server port ' + PORT));

function shutdown() {
  console.log('kapatiliyor...');
  for (const ws of wss.clients) { try { ws.close(1001, 'restart'); } catch (_) {} }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

module.exports = { server, wss };
