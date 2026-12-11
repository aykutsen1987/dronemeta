'use strict';
// Yerel duman testi: 2 oyuncu katilir, bot dolgulu oyun baslar, state/snap/claim/host-gecisi dogrulanir.
process.env.PORT = '18080';
process.env.LOBBY_WAIT_MS = '1500';
const WebSocket = require('ws');
const { server } = require('../server');

const url = 'ws://localhost:18080';
const fail = (m) => { console.error('FAIL:', m); process.exit(1); };
const wait = (ms) => new Promise(r => setTimeout(r, ms));

function client(name) {
  const ws = new WebSocket(url);
  const c = { ws, name, msgs: [], id: null };
  ws.on('message', d => { const m = JSON.parse(d.toString()); c.msgs.push(m); if (m.t === 'joined') c.id = m.id; });
  c.open = new Promise(r => ws.on('open', r));
  c.send = o => ws.send(JSON.stringify(o));
  c.find = t => c.msgs.find(m => m.t === t);
  c.all = t => c.msgs.filter(m => m.t === t);
  return c;
}

(async () => {
  await wait(300);
  const a = client('Ali'), b = client('Veli');
  await Promise.all([a.open, b.open]);
  a.send({ t: 'join', name: 'Ali', level: 5 });
  b.send({ t: 'join', name: 'Veli', level: 5 });
  await wait(2400);

  const sa = a.find('start'), sb = b.find('start');
  if (!sa || !sb) fail('start mesaji gelmedi');
  if (sa.bots !== 2) fail('bot sayisi 2 olmali: ' + sa.bots);
  if (sa.seed !== sb.seed) fail('seed ayni olmali');
  if (sa.host !== a.id) fail('host ilk oyuncu olmali');
  console.log('OK lobi + bot dolgusu (bots=' + sa.bots + ', host=' + sa.host + ')');

  a.send({ t: 'state', e: [
    { id: a.id, p: [1, 2, 3], r: [0, 0, 0, 1], v: [0, 0, 1], pr: 3, sc: 20, fin: 0, ft: -1 },
    { id: 'b1', p: [5, 5, 5], r: [0, 0, 0, 1], v: [0, 0, 0], pr: 1, sc: 10, fin: 0, ft: -1 },
    { id: p2(b), p: [9, 9, 9], r: [0, 0, 0, 1], v: [0, 0, 0], pr: 0, sc: 0, fin: 0, ft: -1 }   // sahte kimlik: reddedilmeli
  ] });
  await wait(300);
  const snap = b.all('snap').pop();
  if (!snap) fail('snap yok');
  const ids = snap.e.map(e => e.id).sort().join(',');
  if (ids !== [a.id, 'b1'].sort().join(',')) fail('snap icerigi hatali: ' + ids);
  console.log('OK state/snap, sahte kimlik reddedildi');

  b.send({ t: 'claim', by: b.id, key: 105 });
  a.send({ t: 'claim', by: a.id, key: 105 });
  await wait(250);
  const ca = a.all('claimed'), cb = b.all('claimed');
  if (ca.length !== 1 || cb.length !== 1 || ca[0].by !== b.id) fail('claim: ilk gelen kazanmali');
  console.log('OK claim (ilk gelen: ' + ca[0].by + ')');

  a.ws.close();
  await wait(300);
  const h = b.find('host');
  if (!h || h.host !== b.id) fail('host gecisi olmadi');
  if (!b.find('left')) fail('left mesaji yok');
  console.log('OK host gecisi + left');

  b.ws.close();
  await wait(200);
  console.log('TUM TESTLER GECTI');
  server.close(); process.exit(0);
})();

function p2(c) { return c.id; }
