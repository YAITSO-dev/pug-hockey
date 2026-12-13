// Pug Hockey — мини-сервер v1.1.1 (протокол 1)
// Запуск: npm i ws && node server.js  →  http://localhost:3000
const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { WebSocketServer } = require('ws');

const APP = '1.1.1';
const PROTOCOL = 1;
const SEARCH_MS = 10000;  // сколько ждём второго игрока
const IDLE_MS = 6000;     // молчание дольше этого = обрыв (лимит 3–5 сек)
const TICK_MS = 500;
const PORT = process.env.PORT || 3000;

const queue = [];         // игроки в поиске
const rooms = new Set();  // активные комнаты { host, guest }

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/' || urlPath === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    const st = fs.createReadStream(path.join(__dirname, 'index.html'));
    st.on('error', () => { if (!res.headersSent) res.writeHead(500); res.end('index.html not found'); });
    return st.pipe(res);
  }
  res.writeHead(404).end();
});
const wss = new WebSocketServer({ server, path: '/ws' });

const clamp01 = v => Math.min(1, Math.max(0, Number(v) || 0));
const send = (p, o) => { if (p && p.ws.readyState === 1) p.ws.send(JSON.stringify(o)); };
const other = (room, p) => (room.host === p ? room.guest : room.host);

function unqueue(p) {
  const i = queue.indexOf(p);
  if (i >= 0) queue.splice(i, 1);
  clearTimeout(p.timer);
  p.timer = null;
}

function makeRoom(host, guest) {
  const room = { host, guest };
  rooms.add(room);
  host.room = guest.room = room;
  host.seen = guest.seen = Date.now();
  send(host, { t: 'match_found', role: 'host', color: 'blue', nick: guest.nick || '' });
  send(guest, { t: 'match_found', role: 'guest', color: 'red', nick: host.nick || '' });
}

// Закрыть комнату из-за выхода, обрыва или таймаута: второму уходит opponent_left
function closeRoom(room, who, reason) {
  if (!rooms.delete(room)) return;
  room.host.room = room.guest.room = null;
  if (reason === 'timeout') send(who, { t: 'room_closed', reason });
  send(other(room, who), { t: 'opponent_left', reason });
}

// Контроль обрыва: нет пакетов дольше IDLE_MS → комнату закрываем
setInterval(() => {
  const now = Date.now();
  for (const room of rooms)
    for (const p of [room.host, room.guest])
      if (now - p.seen > IDLE_MS) { closeRoom(room, p, 'timeout'); break; }
}, TICK_MS);

wss.on('connection', ws => {
  const p = { ws, seen: Date.now(), room: null, timer: null, hello: false, nick: '' };

  ws.on('message', raw => {
    p.seen = Date.now();
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    // Первое сообщение: { app, protocol } — проверка совместимости
    if (!p.hello) {
      if (m.protocol !== PROTOCOL) {
        send(p, { t: 'incompatible', protocol: PROTOCOL });
        return ws.close();
      }
      p.hello = true;
      console.log('client', m.app);
      return send(p, { t: 'hello_ok', protocol: PROTOCOL, server: APP });
    }

    const room = p.room;
    switch (m.t) {
      case 'find':
        if (room || queue.includes(p)) break;
        p.nick = typeof m.nick === 'string' ? m.nick.replace(/[<>]/g, '').trim().slice(0, 18) : '';
        if (queue.length) {
          const host = queue.shift();   // первый в очереди — хост (Синий)
          clearTimeout(host.timer);
          host.timer = null;
          makeRoom(host, p);
        } else {
          queue.push(p);
          send(p, { t: 'queued', sec: SEARCH_MS / 1000 });
          p.timer = setTimeout(() => { unqueue(p); send(p, { t: 'start_bot' }); }, SEARCH_MS);
        }
        break;

      case 'pos':   // бита игрока, 20–30 раз в секунду; доли поля 0..1
        if (room) send(other(room, p), { t: 'pos', x: clamp01(m.x), y: clamp01(m.y) });
        break;

      case 'state': // только хост считает физику: шайба, счёт, фаза
        if (room && room.host === p) send(room.guest, {
          t: 'state',
          puck: [clamp01(m.puck?.[0]), clamp01(m.puck?.[1])],
          sc: { p: Number(m.sc?.p) || 0, b: Number(m.sc?.b) || 0 },
          ph: ['count', 'play', 'goal'].includes(m.ph) ? m.ph : 'play',
          pt: Number(m.pt) || 0,
          left: Number(m.left) || 0,
          ot: !!m.ot,
        });
        break;

      case 'end': // хост доиграл матч: передаём результат и закрываем комнату без opponent_left
        if (room && room.host === p) {
          send(room.guest, { t: 'end', res: [0, 0.5, 1].includes(m.res) ? m.res : 0.5 });
          rooms.delete(room);
          room.host.room = room.guest.room = null;
        }
        break;

      case 'leave': // сдача
        if (room) closeRoom(room, p, 'leave');
        break;
    }
  });

  ws.on('close', () => {
    unqueue(p);
    if (p.room) closeRoom(p.room, p, 'disconnect');
  });
});

function getLocalIP() {
  for (const list of Object.values(os.networkInterfaces())) {
    for (const net of list) {
      if (net.family === 'IPv4' && !net.internal) return net.address;
    }
  }
  return 'localhost';
}

server.listen(PORT, '0.0.0.0', () => {
  const ip = getLocalIP();
  console.log(`Pug Hockey ${APP} (protocol ${PROTOCOL})`);
  console.log(`  На ПК:       http://localhost:${PORT}`);
  console.log(`  С телефона:  http://${ip}:${PORT}`);
});