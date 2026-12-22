// Pug Hockey — мини-сервер v1.3.1 (протокол 1)
// Запуск: npm i ws && node server.js  →  http://localhost:3000
//
// Протокол не менялся: клиенты 1.1.x, 1.2.x и 1.3 работают с этим сервером вместе.
// Переменные окружения (все необязательные):
//   PORT=3000        порт
//   MAX_PER_IP=20    сколько одновременных соединений можно с одного IP
//   TRUST_PROXY=1    брать IP из X-Forwarded-For (если сервер стоит за nginx / Caddy / Cloudflare)
//
// Что нового в 1.3:
//   • приватные комнаты по коду (3 цифры + 1 заглавная латинская буква, например 482K)
//   • сообщения create_private, join_private, cancel_private → private_created / private_error
//   • приватные матчи помечаются флагом private: true (не влияют на ELO и не смешиваются с очередью)
//   • автоочистка ожидающих приватных комнат через 5 минут и при отключении создателя
//   • антиспам-лимиты на создание/вход в приватные комнаты и поле privateRooms в /api/stats
const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { WebSocketServer } = require('ws');

const APP = '1.3.1';
const PROTOCOL = 1;
const PORT = Number(process.env.PORT) || 3000;
const MAX_PER_IP = Number(process.env.MAX_PER_IP) || 20;
const TRUST_PROXY = process.env.TRUST_PROXY === '1';

const SEARCH_MS = 10000;       // сколько ждём второго игрока в случайном поиске
const IDLE_MS = 6000;          // молчание в матче дольше этого = обрыв
const HELLO_MS = 5000;         // первое сообщение {app, protocol} должно прийти за это время
const PING_MS = 15000;         // WebSocket ping: нет pong за целый цикл — соединение мёртвое
const TICK_MS = 500;
const MAX_PAYLOAD = 2048;      // байт на одно сообщение (штатные ~150)
const RATE_LIMIT = 300;        // сообщений/сек (штатно до ~125: pos + state по 60 раз в секунду)
const EMOTE_MS = 1000;         // минимальная пауза между эмодзи одного игрока
const EMOTES = 6;              // допустимые id эмодзи: 0..5 (5 = "Привет!")

const PRIVATE_CODE_RE = /^\d{3}[A-Z]$/;
const PRIVATE_TTL_MS = 5 * 60 * 1000; // ожидание приватной комнаты: максимум 5 минут
const PRIVATE_CMD_MS = 800;           // пауза между create_private / join_private одного игрока
const MAX_PRIVATE_PER_IP = 3;         // максимум ожидающих приватных комнат с одного IP
const MAX_PRIVATE_ROOMS = 500;        // общий лимит ожидающих приватных комнат

const queue = [];                // игроки в случайном поиске
const rooms = new Set();         // активные комнаты { host, guest, private, code }
const privateRooms = new Map();  // ожидающие приватные комнаты: code -> { code, host, ip, createdAt, timer }
const ipCount = new Map();
const stats = { since: Date.now(), matches: 0, privateMatches: 0, botFallbacks: 0, rejected: 0 };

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
      online: wss.clients.size,      // подключённых игроков (поиск, ожидание комнаты или матч)
      searching: queue.length,
      playing: rooms.size * 2,
      rooms: rooms.size,
      privateRooms: privateRooms.size, // ожидающие приватные комнаты по коду
      matches: stats.matches,        // случайных матчей с момента запуска
      privateMatches: stats.privateMatches,
      botFallbacks: stats.botFallbacks,
      uptime: Math.round(process.uptime()),
    }));
  }

  res.writeHead(404).end();
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_PAYLOAD });

const fin = (v, d = 0) => { const n = Number(v); return Number.isFinite(n) ? n : d; };
const clamp01 = v => Math.min(1, Math.max(0, fin(v)));
const clampElo = v => Math.max(100, Math.min(5000, Math.round(Number(v) || 1000)));
const send = (p, o) => { if (p && p.ws.readyState === 1) p.ws.send(JSON.stringify(o)); };
const other = (room, p) => (room.host === p ? room.guest : room.host);
const cleanNick = s => (typeof s === 'string' ? s.replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, 18) : '');
const normalizeCode = s => (typeof s === 'string' ? s.replace(/\s+/g, '').toUpperCase() : '');

function isCodeInUse(code) {
  if (privateRooms.has(code)) return true;
  for (const room of rooms) {
    if (room.code === code) return true;
  }
  return false;
}

function genPrivateCode() {
  for (let i = 0; i < 64; i++) {
    const digits = String(Math.floor(Math.random() * 1000)).padStart(3, '0');
    const letter = String.fromCharCode(65 + Math.floor(Math.random() * 26));
    const code = digits + letter;
    if (!isCodeInUse(code)) return code;
  }
  // запасной детерминированный перебор, если пространство почти заполнено
  for (let n = 0; n < 1000; n++) {
    const digits = String(n).padStart(3, '0');
    for (let l = 0; l < 26; l++) {
      const code = digits + String.fromCharCode(65 + l);
      if (!isCodeInUse(code)) return code;
    }
  }
  return null;
}

function countPrivateByIp(ip) {
  let c = 0;
  for (const entry of privateRooms.values()) {
    if (entry.ip === ip) c++;
  }
  return c;
}

function deletePrivateRoom(code, notifyHost, reason) {
  if (!code) return;
  const entry = privateRooms.get(code);
  if (!entry) return;
  privateRooms.delete(code);
  clearTimeout(entry.timer);
  entry.timer = null;
  if (entry.host.privateCode === code) entry.host.privateCode = null;
  if (notifyHost) send(entry.host, { t: 'private_error', reason: reason || 'expired' });
}

function unqueue(p) {
  const i = queue.indexOf(p);
  if (i >= 0) queue.splice(i, 1);
  clearTimeout(p.timer);
  p.timer = null;
}

function makeRoom(host, guest, opts = {}) {
  const isPrivate = !!opts.private;
  const code = isPrivate ? (opts.code || null) : null;
  const room = { host, guest, ended: false, rematch: new Set(), private: isPrivate, code };
  rooms.add(room);
  if (isPrivate) stats.privateMatches++; else stats.matches++;
  host.room = guest.room = room;
  host.seen = guest.seen = Date.now();
  send(host, { t: 'match_found', role: 'host', color: 'blue', nick: guest.nick || '', elo: guest.elo || 1000, private: isPrivate, ...(code ? { code } : {}) });
  send(guest, { t: 'match_found', role: 'guest', color: 'red', nick: host.nick || '', elo: host.elo || 1000, private: isPrivate, ...(code ? { code } : {}) });
}

// Закрыть комнату из-за выхода, обрыва или таймаута: второму уходит opponent_left
function closeRoom(room, who, reason) {
  if (!rooms.delete(room)) return;
  room.host.room = room.guest.room = null;
  if (room.ended) {
    send(other(room, who), { t: 'rematch_no' });
    return;
  }
  if (reason === 'timeout') send(who, { t: 'room_closed', reason });
  send(other(room, who), { t: 'opponent_left', reason });
}

// Контроль обрыва в матче и автоочистка просроченных приватных комнат
setInterval(() => {
  const now = Date.now();
  for (const room of rooms) {
    if (room.ended) continue;
    for (const p of [room.host, room.guest])
      if (now - p.seen > IDLE_MS) { closeRoom(room, p, 'timeout'); break; }
  }
  for (const [code, entry] of privateRooms) {
    if (entry.host.ws.readyState !== 1) {
      deletePrivateRoom(code, false, 'disconnect');
    } else if (now - entry.createdAt >= PRIVATE_TTL_MS) {
      deletePrivateRoom(code, true, 'expired');
    }
  }
}, TICK_MS);

// Heartbeat: браузер отвечает на ping сам. Нет pong за целый цикл — сокет мёртв.
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch { /* сокет уже закрывается */ }
  }
}, PING_MS);

wss.on('connection', (ws, req) => {
  ws.on('error', () => {});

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
    ws, seen: Date.now(), room: null, privateCode: null, timer: null, hello: false, nick: '', elo: 1000,
    winT: Date.now(), winN: 0, over: 0, emoteAt: 0, privAt: 0, ip,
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
    if (!m || typeof m !== 'object' || Array.isArray(m)) return;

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
        if (room && room.ended) closeRoom(room, p, 'leave');
        if (p.privateCode) deletePrivateRoom(p.privateCode, false, 'cancelled');
        if (p.room || queue.includes(p)) break;
        p.nick = cleanNick(m.nick);
        p.elo = clampElo(m.elo);
        // первый живой в очереди — хост (Синий); умершие сокеты пропускаем
        let host = null;
        while (queue.length && !host) {
          const c = queue.shift();
          clearTimeout(c.timer);
          c.timer = null;
          if (c.ws.readyState === 1) host = c;
        }
        if (host) {
          makeRoom(host, p, { private: false });
        } else {
          queue.push(p);
          send(p, { t: 'queued', sec: SEARCH_MS / 1000 });
          p.timer = setTimeout(() => { unqueue(p); stats.botFallbacks++; send(p, { t: 'start_bot' }); }, SEARCH_MS);
        }
        break;
      }

      case 'create_private': {
        if (p.seen - p.privAt < PRIVATE_CMD_MS) {
          send(p, { t: 'private_error', reason: 'rate_limit' });
          break;
        }
        p.privAt = p.seen;
        if (room && room.ended) closeRoom(room, p, 'leave');
        if (p.room) {
          send(p, { t: 'private_error', reason: 'already_in_room' });
          break;
        }
        unqueue(p);
        if (p.privateCode) deletePrivateRoom(p.privateCode, false, 'replaced');
        if (privateRooms.size >= MAX_PRIVATE_ROOMS || countPrivateByIp(ip) >= MAX_PRIVATE_PER_IP) {
          stats.rejected++;
          send(p, { t: 'private_error', reason: 'limit' });
          break;
        }
        const code = genPrivateCode();
        if (!code) {
          send(p, { t: 'private_error', reason: 'limit' });
          break;
        }
        p.nick = cleanNick(m.nick);
        p.elo = clampElo(m.elo);
        const timer = setTimeout(() => deletePrivateRoom(code, true, 'expired'), PRIVATE_TTL_MS);
        privateRooms.set(code, { code, host: p, ip, createdAt: p.seen, timer });
        p.privateCode = code;
        send(p, { t: 'private_created', code, ttl: PRIVATE_TTL_MS / 1000 });
        break;
      }

      case 'join_private': {
        if (p.seen - p.privAt < PRIVATE_CMD_MS) {
          send(p, { t: 'private_error', reason: 'rate_limit' });
          break;
        }
        p.privAt = p.seen;
        const code = normalizeCode(m.code);
        if (!PRIVATE_CODE_RE.test(code)) {
          send(p, { t: 'private_error', reason: 'invalid_code' });
          break;
        }
        if (room && room.ended) closeRoom(room, p, 'leave');
        if (p.room) {
          send(p, { t: 'private_error', reason: 'already_in_room' });
          break;
        }
        const entry = privateRooms.get(code);
        if (!entry) {
          // Проверяем, не занята ли уже эта комната активным матчем
          let full = false;
          for (const r of rooms) { if (r.code === code) { full = true; break; } }
          send(p, { t: 'private_error', reason: full ? 'full' : 'not_found' });
          break;
        }
        if (entry.host === p) {
          send(p, { t: 'private_error', reason: 'self_join' });
          break;
        }
        if (entry.host.ws.readyState !== 1) {
          deletePrivateRoom(code, false, 'disconnect');
          send(p, { t: 'private_error', reason: 'not_found' });
          break;
        }
        unqueue(p);
        if (p.privateCode) deletePrivateRoom(p.privateCode, false, 'cancelled');
        p.nick = cleanNick(m.nick);
        p.elo = clampElo(m.elo);
        const host = entry.host;
        deletePrivateRoom(code, false, 'started');
        makeRoom(host, p, { private: true, code });
        break;
      }

      case 'cancel_private': {
        if (p.privateCode) deletePrivateRoom(p.privateCode, false, 'cancelled');
        break;
      }

      case 'pos':   // бита игрока, 20–60 раз в секунду; доли поля 0..1
        if (room) send(other(room, p), { t: 'pos', x: clamp01(m.x), y: clamp01(m.y) });
        break;

      case 'state': // только хост считает физику: шайба, счёт, фаза
        if (room && room.host === p) send(room.guest, {
          t: 'state',
          puck: [clamp01(m.puck?.[0]), clamp01(m.puck?.[1])],
          sc: { p: fin(m.sc?.p), b: fin(m.sc?.b) },
          ph: ['count', 'play', 'goal'].includes(m.ph) ? m.ph : 'play',
          pt: fin(m.pt),
          left: fin(m.left),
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

      case 'end': // хост доиграл матч: передаём результат и ждём возможного реванша
        if (room && room.host === p && !room.ended) {
          room.ended = true;
          room.rematch.clear();
          send(room.guest, { t: 'end', res: [0, 0.5, 1].includes(m.res) ? m.res : 0.5 });
        }
        break;

      case 'rematch': { // запрос реванша после матча
        if (!room || !room.ended) break;
        room.rematch.add(p);
        if (room.rematch.size >= 2) {
          room.ended = false;
          room.rematch.clear();
          if (room.private) stats.privateMatches++; else stats.matches++;
          // меняем стороны для честности в реванше
          const oldHost = room.host;
          room.host = room.guest;
          room.guest = oldHost;
          room.host.seen = room.guest.seen = Date.now();
          const meta = { private: !!room.private, ...(room.code ? { code: room.code } : {}) };
          send(room.host, { t: 'match_found', role: 'host', color: 'blue', nick: room.guest.nick || '', elo: room.guest.elo || 1000, ...meta });
          send(room.guest, { t: 'match_found', role: 'guest', color: 'red', nick: room.host.nick || '', elo: room.host.elo || 1000, ...meta });
        }
        break;
      }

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
    if (p.privateCode) deletePrivateRoom(p.privateCode, false, 'disconnect');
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
  for (const [code] of privateRooms) deletePrivateRoom(code, false, 'shutdown');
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