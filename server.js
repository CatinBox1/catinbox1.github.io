// server.js — Countdown, интернет-версия
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT         = parseInt(process.env.PORT || '8080', 10);
const HOST_KEY     = process.env.HOST_KEY || null;      // если задан — только с ?key= можно стать ведущим
const PERSIST      = process.env.PERSIST !== 'false';   // сохранять состояние в файл
const STATE_FILE   = path.join(__dirname, 'game_state.json');

/* =========================================================
   СОСТОЯНИЕ
   ========================================================= */
let currentState = null;
let initRequestSent = false;
let timerHandle = null;

function loadStateFromDisk() {
  if (!PERSIST) return;
  try {
    if (fs.existsSync(STATE_FILE)) {
      currentState = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      console.log('↻ Состояние загружено');
    }
  } catch (e) { console.error('load state failed:', e); }
}
function persistState() {
  if (!PERSIST) return;
  try {
    if (currentState) fs.writeFileSync(STATE_FILE, JSON.stringify(currentState));
    else if (fs.existsSync(STATE_FILE)) fs.unlinkSync(STATE_FILE);
  } catch (e) { /* readonly FS — игнорируем */ }
}

/* =========================================================
   СЕРВЕРНЫЙ ТАЙМЕР (авторитетный)
   ========================================================= */
function scheduleTimer() {
  if (timerHandle) { clearTimeout(timerHandle); timerHandle = null; }
  if (!currentState) return;
  if (!currentState.timerEndsAt || !currentState.pendingTimerAction) return;
  const delay = Math.max(0, currentState.timerEndsAt - Date.now());
  console.log(`⏱  таймер сработает через ${delay} мс (${currentState.pendingTimerAction})`);
  timerHandle = setTimeout(onTimerFire, delay);
}

function onTimerFire() {
  timerHandle = null;
  if (!currentState || !currentState.pendingTimerAction) return;
  const action = currentState.pendingTimerAction;
  currentState.pendingTimerAction = null;
  currentState.timerEndsAt = null;

  if (action === 'roundEnd') {
    // логика та же, что в клиенте
    if (roundTypeServer(currentState.round) === 'conundrum') {
      currentState.phase = 'done';
      currentState.lastResult = [0, 0];
      currentState.conundrumState.revealed = true;
    } else {
      currentState.phase = 'answers';
    }
  } else if (action === 'handoverEnd') {
    currentState.phase = 'done';
    currentState.lastResult = [0, 0];
    currentState.conundrumState.revealed = true;
  }

  persistState();
  broadcast();
  console.log(`✔ таймер выполнен: ${action} → phase=${currentState.phase}`);
}

function roundTypeServer(r) {
  if (r <= 10) return r % 2 === 1 ? 'letters' : 'numbers';
  if (r <= 13) return 'letters';
  if (r === 14) return 'numbers';
  return 'conundrum';
}

/* =========================================================
   СТАТИКА
   ========================================================= */
const MIME = {
  '.html':'text/html; charset=utf-8', '.js':'application/javascript; charset=utf-8',
  '.css':'text/css; charset=utf-8',   '.json':'application/json; charset=utf-8',
  '.png':'image/png', '.svg':'image/svg+xml', '.ico':'image/x-icon',
};

function handleRequest(req, res) {
  // healthcheck для PaaS
  if (req.url === '/health' || req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok');
  }
  let urlPath = decodeURIComponent(req.url.split('?')[0]);
  if (urlPath === '/') urlPath = '/index.html';
  const filePath = path.join(__dirname, urlPath);
  if (!filePath.startsWith(__dirname)) { res.writeHead(403); return res.end('Forbidden'); }

  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(filePath)] || 'application/octet-stream' });
    res.end(data);
  });
}

let server;
if (process.env.HTTPS_KEY_FILE && process.env.HTTPS_CERT_FILE) {
  const key  = fs.readFileSync(process.env.HTTPS_KEY_FILE);
  const cert = fs.readFileSync(process.env.HTTPS_CERT_FILE);
  server = https.createServer({ key, cert }, handleRequest);
  console.log('🔒 HTTPS включён (прямой)');
} else {
  server = http.createServer(handleRequest);
  console.log('🔓 HTTP (за reverse-proxy → HTTPS)');
}

/* =========================================================
   WEBSOCKET
   ========================================================= */
const wss = new WebSocket.Server({ server, maxPayload: 2 * 1024 * 1024 });

function broadcast() {
  if (!currentState) return;
  const msg = JSON.stringify({ type: 'state', state: currentState });
  for (const c of wss.clients) if (c.readyState === 1) c.send(msg);
}

function hostsOnlineCount() {
  let n = 0;
  for (const c of wss.clients) if (c.isHost && c.readyState === 1) n++;
  return n;
}

// heartbeat каждые 25 с — не даёт прокси закрыть соединение по idle-таймауту
const hbInterval = setInterval(() => {
  wss.clients.forEach(ws => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, 25000);
wss.on('close', () => clearInterval(hbInterval));

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.isHost  = false;
  ws.role    = 'viewer';

  ws.on('pong', () => { ws.isAlive = true; });

  // первичная синхронизация времени
  ws.send(JSON.stringify({ type: 'time_sync', serverTime: Date.now() }));
  if (currentState) ws.send(JSON.stringify({ type: 'state', state: currentState }));

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch { return; }

    /* --- hello / auth --- */
    if (data.type === 'hello') {
      const role = data.role || 'viewer';
      const wantsHost = role === 'host' || role === 'all';

      if (wantsHost && HOST_KEY && data.key !== HOST_KEY) {
        ws.isHost = false;
        ws.role = 'viewer';
        ws.send(JSON.stringify({ type: 'hello_ok', role, isHost: false,
                                 authError: 'Неверный ключ ведущего' }));
        return;
      }

      ws.isHost = wantsHost;
      ws.role = role;
      ws.send(JSON.stringify({ type: 'hello_ok', role, isHost: ws.isHost }));

      // если это первый хост и состояния ещё нет — просим инициализировать
      if (ws.isHost && !currentState && !initRequestSent) {
        initRequestSent = true;
        ws.send(JSON.stringify({ type: 'init_request' }));
      }
      return;
    }

    /* --- time sync --- */
    if (data.type === 'time_ping') {
      ws.send(JSON.stringify({ type: 'time_sync', serverTime: Date.now(), clientTime: data.clientTime }));
      return;
    }

    /* --- полный state: только хост --- */
    if (data.type === 'state') {
  if (!ws.isHost) return;
  const incoming = data.state;
  if (!incoming) return;

  // Явный сброс (newGame / initRound / previousRound) — не сливаем, берём как есть
  const isReset = incoming._fullReset === true;
  delete incoming._fullReset;

  if (!isReset && currentState && currentState.answerTimestamps && incoming.answerTimestamps) {
    for (let i = 0; i < 2; i++) {
      const curTs = currentState.answerTimestamps[i] || 0;
      const incTs = incoming.answerTimestamps[i] || 0;
      if (curTs > incTs) {
        incoming.answers[i] = currentState.answers[i];
        incoming.answerTimestamps[i] = curTs;
      }
    }
  }

  currentState = incoming;
  persistState();
  scheduleTimer();

  // Рассылаем — с флагом _fullReset, чтобы клиенты тоже пропустили merge
  const payload = isReset
    ? { type: 'state', state: { ...currentState, _fullReset: true } }
    : { type: 'state', state: currentState };
  const msg = JSON.stringify(payload);
  for (const c of wss.clients) if (c.readyState === 1) c.send(msg);
  return;
}

    /* --- ответ игрока (любой клиент) --- */
    if (data.type === 'setAnswer') {
      if (!currentState) return;
      const i = data.p - 1;
      if (i < 0 || i > 1) return;
      const curTs = (currentState.answerTimestamps || [0,0])[i] || 0;
      if ((data.ts || 0) >= curTs) {
        currentState.answers[i] = data.value || '';
        currentState.answerTimestamps[i] = data.ts || Date.now();
        persistState();
        broadcast();
      }
      return;
    }

    /* --- нажатие СТОП (любой клиент) --- */
    if (data.type === 'buzz') {
      if (!currentState) return;
      if (currentState.phase !== 'running') return;
      const cs = currentState.conundrumState;
      if (cs.buzz) return;
      if (cs.excluded.includes(data.p)) return;
      if (cs.activePlayer && cs.activePlayer !== data.p) return;

      const remaining = Math.max(0, (currentState.timerEndsAt - Date.now()) / 1000);
      cs.buzz = { player: data.p, remaining };
      currentState.timerEndsAt = null;
      currentState.pendingTimerAction = null;
      currentState.phase = 'answers';
      if (timerHandle) { clearTimeout(timerHandle); timerHandle = null; }
      persistState();
      broadcast();
      return;
    }

    /* --- сброс: только хост --- */
    if (data.type === 'reset') {
      if (!ws.isHost) return;
      currentState = null;
      initRequestSent = false;
      if (timerHandle) { clearTimeout(timerHandle); timerHandle = null; }
      persistState();
      for (const c of wss.clients) if (c.readyState === 1) c.send(JSON.stringify({ type: 'reset' }));
    }
  });

  ws.on('close', () => {
    // если хост отключился — сообщаем остальным
    if (currentState) {
      // (не критично для игры, но полезно для UX — можно логировать)
    }
  });
});

/* =========================================================
   СТАРТ
   ========================================================= */
loadStateFromDisk();
if (currentState) {
  // если сервер перезапустился во время раунда — либо досрочно выполняем, либо планируем
  if (currentState.timerEndsAt) {
    if (currentState.timerEndsAt <= Date.now()) onTimerFire();
    else scheduleTimer();
  }
}

server.listen(PORT, '0.0.0.0', () => {
  console.log('\n═══════════════════════════════════════════');
  console.log('  Countdown server запущен');
  console.log(`  Порт:      ${PORT}`);
  console.log(`  HOST_KEY:  ${HOST_KEY ? 'задан' : 'НЕ ЗАДАН (любой может стать ведущим!)'}`);
  console.log(`  Persist:   ${PERSIST ? 'вкл' : 'выкл'}`);
  console.log('═══════════════════════════════════════════\n');
});
