// Pug Hockey — мини-сервер v1.2.0 (протокол 1)
// Запуск: npm i ws && node server.js  →  http://localhost:3000
//
// Протокол не менялся: клиенты 1.1.x и 1.2 работают с этим сервером вместе.
// Переменные окружения (все необязательные):
//   PORT=3000        порт
//   MAX_PER_IP=20    сколько одновременных соединений можно с одного IP
//   TRUST_PROXY=1    брать IP из X-Forwarded-For (если сервер стоит за nginx / Caddy / Cloudflare)
//
// Что нового в 1.2:
//   • не падает от мусора: пустой/некорректный JSON, ошибки сокета, непойманные исключения
//   • heartbeat: «мёртвые» соединения (метро, смена сети) вычищаются за ~30 сек, даже из очереди поиска
//   • защита: лимит размера сообщения, лимит частоты, лимит соединений с одного IP, таймаут «hello»
//   • в матч не попадает игрок, чей сокет уже умер, пока он стоял в очереди
//   • эмодзи в онлайн-матче: сервер пересылает id 0..4 соопернику (не чаще раза в секунду)
//   • GET /api/stats и /health: счётчики для статуса на кнопке «Онлайн» и для мониторинга
//   • аккуратная остановка по Ctrl+C / SIGTERM
const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { WebSocketServer } = require('ws');

const APP = '1.2.0';
const PROTOCOL = 1;
const PORT = Number(process.env.PORT) || 3000;
const MAX_PER_IP = Number(process.env.MAX_PER_IP) || 20;
const TRUST_PROXY = process.env.TRUST_PROXY === '1';

const SEARCH_MS = 10000;  // сколько ждём второго игрока
const IDLE_MS = 6000;     // молчание в матче дольше этого = обрыв (лимит 3–5 сек)
const HELLO_MS = 5000;    // первое сообщение {app, protocol} должно прийти за это время
const PING_MS = 15000;    // WebSocket ping: нет pong за целый цикл — соединение мёртвое
const TICK_MS = 500;
const MAX_PAYLOAD = 2048; // байт на одно сообщение (штатные ~150)
const RATE_LIMIT = 300;   // сообщений/сек (штатно до ~125: pos + state по 60 раз в секунду)
const EMOTE_MS = 1000;    // минимальная пауза между эмодзи одного игрока
const EMOTES = 5;         // допустимые id эмодзи: 0..4

const queue = [];         // игроки в поиске
const rooms = new Set();  // активные комнаты { host, guest }
const ipCount = new Map();
const stats = { since: Date.now(), matches: 0, botFallbacks: 0, rejected: 0 };

const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const ipOf = req => {
  if (TRUST_PROXY) {
    const f = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
    if (f) return f;
  }
  return req.socket.remoteAddress || '?';
};

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405, { Allow: 'GET, HEAD' });
    return res.end();
  }
  const urlPath = (req.url || '/').split('?')[0];

  if (urlPath === '/' || urlPath === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    if (req.method === 'HEAD') return res.end();
    const st = fs.createReadStream(path.join(__dirname, 'index.html'));
    st.on('error', () => { if (!res.headersSent) res.writeHead(500); res.end('index.html not found'); });
    return st.pipe(res);
  }

  if (urlPath === '/api/stats' || urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    if (req.method === 'HEAD') return res.end();
    return res.end(JSON.stringify({
      ok: true,
      app: APP,
      protocol: PROTOCOL,
      online: wss.clients.size,      // подключённых игроков (соединение живёт только пока идёт поиск или матч)
      searching: queue.length,
      playing: rooms.size * 2,
      rooms: rooms.size,
      matches: stats.matches,        // матчей с момента запуска
      botFallbacks: stats.botFallbacks,
      uptime: Math.round(process.uptime()),
    }));
  }

  res.writeHead(404).end();
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_PAYLOAD });

const clamp01 = v => Math.min(1, Math.max(0, Number(v) || 0));
const send = (p, o) => { if (p && p.ws.readyState === 1) p.ws.send(JSON.stringify(o)); };
const other = (room, p) => (room.host === p ? room.guest : room.host);
const cleanNick = s => (typeof s === 'string' ? s.replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, 18) : '');

function unqueue(p) {
  const i = queue.indexOf(p);
  if (i >= 0) queue.splice(i, 1);
  clearTimeout(p.timer);
  p.timer = null;
}

function makeRoom(host, guest) {
  const room = { host, guest };
  rooms.add(room);
  stats.matches++;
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

// Контроль обрыва в матче: нет пакетов дольше IDLE_MS → комнату закрываем
setInterval(() => {
  const now = Date.now();
  for (const room of rooms)
    for (const p of [room.host, room.guest])
      if (now - p.seen > IDLE_MS) { closeRoom(room, p, 'timeout'); break; }
}, TICK_MS);

// Heartbeat: браузер отвечает на ping сам. Нет pong за целый цикл — сокет мёртв (например, телефон ушёл из сети).
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch { /* сокет уже закрывается */ }
  }
}, PING_MS);

wss.on('connection', (ws, req) => {
  ws.on('error', () => {}); // без обработчика ошибка сокета (битый кадр, обрыв) могла бы уронить весь процесс

  const ip = ipOf(req);
  const n = ipCount.get(ip) || 0;
  if (n >= MAX_PER_IP) {
    stats.rejected++;
    return ws.close(1013, 'too many connections');
  }
  ipCount.set(ip, n + 1);

  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  const p = {
    ws, seen: Date.now(), room: null, timer: null, hello: false, nick: '',
    winT: Date.now(), winN: 0, over: 0, emoteAt: 0,
  };
  const helloT = setTimeout(() => { if (!p.hello) ws.close(1008, 'hello timeout'); }, HELLO_MS);

  ws.on('message', (raw, isBinary) => {
    p.seen = Date.now();
    if (isBinary) return;

    // Лимит частоты: лишнее молча отбрасываем, а хроническому нарушителю закрываем соединение
    if (p.seen - p.winT >= 1000) { p.winT = p.seen; p.winN = 0; }
    if (++p.winN > RATE_LIMIT) {
      if (++p.over > 1000) ws.close(1008, 'rate limit');
      return;
    }

    let m;
    try { m = JSON.parse(raw.toString()); } catch { return; }
    if (!m || typeof m !== 'object' || Array.isArray(m)) return; // null, числа, строки, массивы

    // Первое сообщение: { app, protocol } — проверка совместимости
    if (!p.hello) {
      if (m.protocol !== PROTOCOL) {
        send(p, { t: 'incompatible', protocol: PROTOCOL });
        return ws.close();
      }
      p.hello = true;
      clearTimeout(helloT);
      log('client', String(m.app || '?').slice(0, 16));
      return send(p, { t: 'hello_ok', protocol: PROTOCOL, server: APP });
    }

    const room = p.room;
    switch (m.t) {
      case 'find': {
        if (room || queue.includes(p)) break;
        p.nick = cleanNick(m.nick);
        // первый живой в очереди — хост (Синий); умершие сокеты пропускаем
        let host = null;
        while (queue.length && !host) {
          const c = queue.shift();
          clearTimeout(c.timer);
          c.timer = null;
          if (c.ws.readyState === 1) host = c;
        }
        if (host) {
          makeRoom(host, p);
        } else {
          queue.push(p);
          send(p, { t: 'queued', sec: SEARCH_MS / 1000 });
          p.timer = setTimeout(() => { unqueue(p); stats.botFallbacks++; send(p, { t: 'start_bot' }); }, SEARCH_MS);
        }
        break;
      }

      case 'pos':   // бита игрока, 20–60 раз в секунду; доли поля 0..1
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

      case 'emote': { // дружеские эмодзи: только заранее известные id, не чаще EMOTE_MS
        if (!room || !Number.isInteger(m.id) || m.id < 0 || m.id >= EMOTES) break;
        if (p.seen - p.emoteAt < EMOTE_MS) break;
        p.emoteAt = p.seen;
        send(other(room, p), { t: 'emote', id: m.id });
        break;
      }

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
    clearTimeout(helloT);
    const left = (ipCount.get(ip) || 1) - 1;
    if (left > 0) ipCount.set(ip, left); else ipCount.delete(ip);
    unqueue(p);
    if (p.room) closeRoom(p.room, p, 'disconnect');
  });
});

// Сервер не должен падать из-за одной плохой ситуации: пишем в лог и работаем дальше
wss.on('error', e => console.error('wss error:', e.message));
process.on('uncaughtException', e => console.error('uncaughtException:', e));
process.on('unhandledRejection', e => console.error('unhandledRejection:', e));
server.on('error', e => {
  if (e.code === 'EADDRINUSE') console.error(`Порт ${PORT} занят. Запусти на другом: PORT=3001 node server.js`);
  else console.error(e);
  process.exit(1);
});

function getLocalIP() {
  for (const list of Object.values(os.networkInterfaces())) {
    for (const net of list) {
      if (net.family === 'IPv4' && !net.internal) return net.address;
    }
  }
  return 'localhost';
}

function shutdown(sig) {
  log(`${sig}: останавливаюсь`);
  clearInterval(heartbeat);
  for (const ws of wss.clients) { try { ws.close(1001, 'server restart'); } catch { /* уже закрыт */ } }
  wss.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1500).unref();
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

server.listen(PORT, '0.0.0.0', () => {
  const ip = getLocalIP();
  console.log(`Pug Hockey ${APP} (protocol ${PROTOCOL})`);
  console.log(`  На ПК:       http://localhost:${PORT}`);
  console.log(`  С телефона:  http://${ip}:${PORT}`);
  console.log(`  Статус:      http://localhost:${PORT}/api/stats`);
});
