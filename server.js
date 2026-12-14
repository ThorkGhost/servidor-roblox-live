'use strict';

/*
 * Servidor Ponte Roblox
 * ---------------------------------------------------------------------------
 * Liga a Live do TikTok (chat + presentes) e o webhook do LivePix ao jogo Roblox.
 * O Roblox consulta este servidor por polling (POST / ou POST /poll) e recebe
 * os nicks novos para a fila (Comum ou VIP).
 *
 * Contrato com o Roblox (LiveBridge):
 *   Recebe:  { "roomCode": "2QMQ-Y7BJ", "tiktok": "streamer", "goal": 15, "cursor": null }
 *   Devolve: { "ok": true, "cursor": "novo_cursor",
 *              "events": [ { "id": "evt_1", "nick": "NickRoblox", "type": "Comum" } ] }
 *
 * Variaveis de ambiente (todas opcionais):
 *   PORT        porta (o Render define sozinho)
 *   BRIDGE_KEY  se definida, toda chamada precisa de ?key=SUA_CHAVE na URL
 *               (use a mesma URL com ?key=... no Roblox e no webhook do LivePix)
 *   MAX_ROOMS   maximo de salas simultaneas (padrao 20)
 *   SIGN_API_KEY  chave da Euler Stream (evita o erro 403 "Failed to sign request")
 */

const crypto = require('crypto');
const express = require('express');
const { TikTokLiveConnection, SignConfig } = require('tiktok-live-connector');

// ============ CONFIGURACAO ============
const PORT = Number(process.env.PORT) || 3000;
const BRIDGE_KEY = process.env.BRIDGE_KEY || '';
const MAX_ROOMS = Number(process.env.MAX_ROOMS) || 20;
const SIGN_API_KEY = String(process.env.SIGN_API_KEY || '').trim();

// Chave de assinatura da Euler Stream, definida antes de criar qualquer conexao.
if (SIGN_API_KEY) SignConfig.apiKey = SIGN_API_KEY;

const IDLE_MS = 3 * 60 * 1000; // sala sem polling do Roblox por 3 min e encerrada
const SWEEP_MS = 30 * 1000; // frequencia da limpeza de salas ociosas
const NICK_COOLDOWN_MS = 90 * 1000; // cooldown do !nick por usuario do TikTok
const MAX_EVENTS_PER_RESPONSE = 10;
const MAX_BUFFERED_EVENTS = 200;
const MAX_USERS_PER_ROOM = 5000;
const MAX_PENDING_VIP = 20;
const DEFAULT_GOAL = 15;
const MAX_GOAL = 1000000;
const RETRY_MIN_MS = 10 * 1000;
const RETRY_MAX_MS = 60 * 1000;

const ROOM_RE = /^[A-Z0-9]{4}-[A-Z0-9]{4}$/;
const TIKTOK_RE = /^[A-Za-z0-9_.]{1,40}$/;
const ROBLOX_NICK_RE = /^[A-Za-z0-9_]{3,20}$/;
// "!nick Nick" e "/nick Nick" valem mesmo com texto antes ou depois.
const NICK_CMD_RE = /(?:^|\s)[!/]nick\s+@?(\S+)/i;
const VERSION_TAG = 'ponte-v5';
const CHAT_SAMPLE = 5; // quantos comentarios mostrar no log a cada conexao

// ============ UTILIDADES ============
function log(...args) {
  console.log(new Date().toISOString(), ...args);
}

function safeEqual(a, b) {
  const ba = Buffer.from(String(a));
  const bb = Buffer.from(String(b));
  if (ba.length !== bb.length) return false;
  return crypto.timingSafeEqual(ba, bb);
}

function keyOk(req) {
  if (!BRIDGE_KEY) return true;
  const sent = req.query && typeof req.query.key === 'string' ? req.query.key : '';
  return safeEqual(sent, BRIDGE_KEY);
}

function safeDisconnect(conn) {
  if (!conn) return;
  try {
    conn.removeAllListeners();
    conn.on('error', () => {}); // evita excecao de 'error' sem ouvinte apos remover os listeners
    Promise.resolve(conn.disconnect()).catch(() => {});
  } catch (err) {
    // ignora: a conexao ja pode estar fechada
  }
}

// ============ SALAS ============
/*
 * room = {
 *   code, tiktok, goal, lastPoll,
 *   conn, connecting, connGen, nextRetryAt, retryDelay,
 *   seq, events: [ { seq, id, nick, type } ],
 *   users: Map<uniqueId, { robloxNick, balance, pendingVip, lastNickAt }>,
 *   seenWebhook: Set<string>
 * }
 */
const rooms = new Map();
// Salas substituidas por outra no mesmo @: roomCode -> { handle, lastPoll }
const replaced = new Map();

function createRoom(code) {
  return {
    code,
    tiktok: null,
    goal: DEFAULT_GOAL,
    lastPoll: Date.now(),
    conn: null,
    connecting: false,
    connGen: 0,
    nextRetryAt: 0,
    retryDelay: RETRY_MIN_MS,
    // Parte do relogio para o cursor continuar crescendo mesmo se o servidor reiniciar.
    seq: Date.now(),
    events: [],
    users: new Map(),
    seenWebhook: new Set(),
    stats: { frames: 0, messages: 0, chats: 0 },
    closed: false,
  };
}

function getRoom(code, create) {
  let room = rooms.get(code);
  if (!room && create) {
    if (rooms.size >= MAX_ROOMS) return null;
    room = createRoom(code);
    rooms.set(code, room);
    log(`[sala ${code}] criada (${rooms.size}/${MAX_ROOMS})`);
  }
  return room || null;
}

function closeRoom(room, reason) {
  room.closed = true;
  room.connGen += 1;
  safeDisconnect(room.conn);
  room.conn = null;
  room.connecting = false;
  rooms.delete(room.code);
  log(`[sala ${room.code}] encerrada (${reason}). Salas ativas: ${rooms.size}`);
}

// Um @ so pode ter uma sala: encerra as anteriores quando uma nova assume.
function replaceRooms(code, handle) {
  replaced.delete(code);
  for (const other of Array.from(rooms.values())) {
    if (other.code === code || !other.tiktok || other.tiktok.toLowerCase() !== handle) continue;
    replaced.set(other.code, { handle, lastPoll: Date.now() });
    closeRoom(other, `substituida pela sala ${code} no mesmo @${handle}`);
  }
}

function pushEvent(room, nick, type) {
  room.seq += 1;
  room.events.push({ seq: room.seq, id: `evt_${room.seq}`, nick, type });
  if (room.events.length > MAX_BUFFERED_EVENTS) {
    room.events.splice(0, room.events.length - MAX_BUFFERED_EVENTS);
  }
  log(`[sala ${room.code}] evento ${type}: ${nick}`);
}

function getUser(room, uniqueId) {
  const key = String(uniqueId || '').toLowerCase();
  if (!key) return null;
  let user = room.users.get(key);
  if (!user) {
    if (room.users.size >= MAX_USERS_PER_ROOM) return null;
    user = { robloxNick: null, balance: 0, pendingVip: 0, lastNickAt: 0 };
    room.users.set(key, user);
  }
  return user;
}

// Converte saldo em creditos VIP (descontando a meta) e entrega os que ja tem nick.
// Retorna quantos eventos VIP foram enviados para a fila da sala.
function settleUser(room, user) {
  const goal = room.goal;
  while (user.balance >= goal && user.pendingVip < MAX_PENDING_VIP) {
    user.balance -= goal;
    user.pendingVip += 1;
  }
  let delivered = 0;
  if (user.robloxNick) {
    while (user.pendingVip > 0) {
      pushEvent(room, user.robloxNick, 'VIP');
      user.pendingVip -= 1;
      delivered += 1;
    }
  }
  return delivered;
}

// ============ TIKTOK ============
// O @ de quem enviou (na versao 2.x vem em data.user.displayId).
function senderId(data) {
  const user = (data && data.user) || {};
  return user.displayId || user.uniqueId || (data && data.uniqueId) || user.id;
}

function onChat(room, data) {
  // NFKC converte o "！" de alguns teclados em "!"; remove tambem caracteres invisiveis.
  const text = String((data && (data.content || data.comment)) || '')
    .normalize('NFKC')
    .replace(/[​-‏⁠﻿]/g, '');

  room.stats.chats += 1;
  if (room.stats.chats <= CHAT_SAMPLE) {
    console.log(`[chat] @${senderId(data)}: ${JSON.stringify(text)}`);
  }

  const match = NICK_CMD_RE.exec(text);
  if (!match) {
    if (/nick/i.test(text)) console.log(`[!nick ignorado] formato nao reconhecido: ${JSON.stringify(text)}`);
    return;
  }
  const nick = match[1];
  if (!ROBLOX_NICK_RE.test(nick)) {
    console.log(`[!nick ignorado] nick invalido: ${JSON.stringify(nick)}`);
    return;
  }

  const user = getUser(room, senderId(data));
  if (!user) {
    console.log(`[!nick ignorado] usuario nao identificado (nick ${nick})`);
    return;
  }

  const now = Date.now();
  // O dono da live pode trocar de nick sem esperar (util para testes).
  const isStreamer = String(senderId(data)).toLowerCase() === String(room.tiktok).toLowerCase();
  if (!isStreamer && user.robloxNick && now - user.lastNickAt < NICK_COOLDOWN_MS) {
    console.log(`[!nick ignorado] @${senderId(data)} em cooldown de 90 s (nick ${nick})`);
    return;
  }

  console.log(`[!nick] @${senderId(data)} -> ${nick}`);
  user.robloxNick = nick;
  user.lastNickAt = now;

  // Se havia credito VIP pendente, ele dispara agora e substitui a entrada comum.
  const delivered = settleUser(room, user);
  if (delivered === 0) {
    pushEvent(room, nick, 'Comum');
  }
}

function onGift(room, data) {
  if (!data) return;
  const gift = data.gift || data.extendedGiftInfo || {};
  // Presente em sequencia (rosas etc.): so conta quando a sequencia termina.
  if (gift.type === 1 && !data.repeatEnd) return;

  const diamonds = Number(gift.diamondCount || gift.diamond_count) * (Number(data.repeatCount) || 1);
  if (!Number.isFinite(diamonds) || diamonds <= 0) {
    console.log(`[presente ignorado] sem valor em diamantes (giftId ${data.giftId})`);
    return;
  }

  const user = getUser(room, senderId(data));
  if (!user) return;

  console.log(
    `[presente] @${senderId(data)}: ${gift.name || data.giftId} = ${diamonds} diamantes` +
      ` | nick: ${user.robloxNick || '(ainda sem !nick)'}`
  );
  user.balance += diamonds;
  settleUser(room, user);
}

async function connectRoom(room) {
  const handle = room.tiktok;
  if (!handle) return;
  room.connecting = true;
  room.connGen += 1;
  const gen = room.connGen;

  const conn = new TikTokLiveConnection(handle, {
    processInitialData: false,
    signApiKey: SIGN_API_KEY || undefined,
  });

  const current = () => !room.closed && room.connGen === gen;

  room.stats = { frames: 0, messages: 0, chats: 0 };

  // Contadores de diagnostico: mostram se o TikTok esta mandando dados.
  conn.on('websocketData', () => {
    if (current()) room.stats.frames += 1;
  });
  conn.on('decodedData', () => {
    if (current()) room.stats.messages += 1;
  });
  conn.on('chat', (data) => {
    if (current()) onChat(room, data);
  });
  conn.on('gift', (data) => {
    if (current()) onGift(room, data);
  });
  conn.on('error', (err) => {
    if (current()) log(`[sala ${room.code}] erro TikTok @${handle}:`, err && err.message ? err.message : err);
  });
  conn.on('disconnected', () => {
    if (!current()) return;
    log(`[sala ${room.code}] TikTok @${handle} desconectou`);
    room.conn = null;
    room.nextRetryAt = Date.now() + 5000;
  });

  try {
    await conn.connect();
    if (!current()) {
      safeDisconnect(conn);
      return;
    }
    room.conn = conn;
    room.retryDelay = RETRY_MIN_MS;
    log(`[sala ${room.code}] conectado na live de @${handle}`);
  } catch (err) {
    safeDisconnect(conn);
    if (current()) {
      room.nextRetryAt = Date.now() + room.retryDelay;
      room.retryDelay = Math.min(room.retryDelay * 2, RETRY_MAX_MS);
      log(`[sala ${room.code}] nao conectou em @${handle}: ${err && err.message ? err.message : err}`);
    }
  } finally {
    if (room.connGen === gen) room.connecting = false;
  }
}

function ensureConnection(room) {
  if (room.closed || room.conn || room.connecting || !room.tiktok) return;
  if (Date.now() < room.nextRetryAt) return;
  connectRoom(room);
}

function switchTiktok(room, handle) {
  // Troca de @: derruba a conexao antiga e zera o estado ligado ao streamer anterior.
  room.connGen += 1;
  safeDisconnect(room.conn);
  room.conn = null;
  room.connecting = false;
  room.users = new Map();
  room.nextRetryAt = 0;
  room.retryDelay = RETRY_MIN_MS;
  room.tiktok = handle;
  log(`[sala ${room.code}] streamer definido: @${handle}`);
}

// ============ ROTA DE POLLING (ROBLOX) ============
function fail(res, message) {
  // Sempre HTTP 200 para o Roblox mostrar a mensagem de erro no painel.
  return res.status(200).json({ ok: false, error: message });
}

function handlePoll(req, res) {
  if (!keyOk(req)) return fail(res, 'chave invalida');

  const body = req.body && typeof req.body === 'object' ? req.body : {};

  const code = String(body.roomCode || '').trim().toUpperCase();
  if (!ROOM_RE.test(code)) return fail(res, 'roomCode invalido');

  const handle = String(body.tiktok || '').trim().replace(/^@+/, '');
  if (!TIKTOK_RE.test(handle)) return fail(res, 'tiktok invalido');

  let goal = Math.floor(Number(body.goal));
  if (!Number.isFinite(goal) || goal < 1) goal = DEFAULT_GOAL;
  if (goal > MAX_GOAL) goal = MAX_GOAL;

  const key = handle.toLowerCase();

  // Uma sala ja substituida que continua consultando nao pode derrubar a nova.
  const old = replaced.get(code);
  if (old && old.handle === key) {
    old.lastPoll = Date.now();
    return fail(res, 'sala substituida por outra mais nova');
  }

  const existing = rooms.get(code);
  if (!existing || !existing.tiktok || existing.tiktok.toLowerCase() !== key) {
    replaceRooms(code, key);
  }

  const room = getRoom(code, true);
  if (!room) return fail(res, 'limite de salas atingido');

  room.lastPoll = Date.now();

  if (room.tiktok && room.tiktok.toLowerCase() !== handle.toLowerCase()) {
    switchTiktok(room, handle);
  } else if (!room.tiktok) {
    room.tiktok = handle;
  }

  if (room.goal !== goal) {
    room.goal = goal;
    for (const user of room.users.values()) {
      if (user.balance > 0) settleUser(room, user);
    }
  }

  ensureConnection(room);

  // Cursor: ultimo seq que o Roblox confirmou ter recebido.
  let cursor = Number(body.cursor);
  if (!Number.isFinite(cursor) || cursor < 0) cursor = 0;

  // Descarta o que o Roblox ja recebeu e devolve os proximos.
  room.events = room.events.filter((ev) => ev.seq > cursor);
  const batch = room.events.slice(0, MAX_EVENTS_PER_RESPONSE);
  const newCursor = batch.length > 0 ? batch[batch.length - 1].seq : cursor;

  return res.status(200).json({
    ok: true,
    cursor: String(newCursor),
    events: batch.map((ev) => ({ id: ev.id, nick: ev.nick, type: ev.type })),
  });
}

// ============ WEBHOOK DO LIVEPIX ============
const MESSAGE_KEYS = /^(message|mensagem|msg|comment|comentario|comentário|text|texto)$/i;

function findMessage(obj, depth) {
  if (!obj || typeof obj !== 'object' || depth > 4) return null;
  for (const [key, value] of Object.entries(obj)) {
    if (typeof value === 'string' && MESSAGE_KEYS.test(key) && value.trim()) return value;
  }
  for (const value of Object.values(obj)) {
    if (value && typeof value === 'object') {
      const found = findMessage(value, depth + 1);
      if (found) return found;
    }
  }
  return null;
}

function findWebhookId(payload) {
  const candidates = [
    payload && payload.id,
    payload && payload.reference,
    payload && payload.resource && payload.resource.id,
    payload && payload.resource && payload.resource.reference,
    payload && payload.data && payload.data.id,
  ];
  for (const c of candidates) {
    if (typeof c === 'string' || typeof c === 'number') return String(c);
  }
  return null;
}

// Extrai o nick do Roblox da mensagem, ignorando valores e textos extras.
function extractNick(message) {
  const text = String(message || '').slice(0, 500);

  // 1) comando explicito: !nick Nick ou /nick Nick
  let m = /(?:^|\s)[!/]nick\s+@?([A-Za-z0-9_]{3,20})(?![A-Za-z0-9_])/i.exec(text);
  if (m) return m[1];

  // 2) @Nick (nao pega e-mails)
  m = /(?:^|[^A-Za-z0-9_])@([A-Za-z0-9_]{3,20})(?![A-Za-z0-9_])/.exec(text);
  if (m) return m[1];

  // 3) primeira palavra que seja um nick Roblox valido (pula numeros e valores em dinheiro)
  for (const raw of text.split(/\s+/)) {
    const token = raw.replace(/^[^A-Za-z0-9_]+|[^A-Za-z0-9_]+$/g, '');
    if (!token) continue;
    if (/^\d+$/.test(token)) continue;
    if (/^r\$?$/i.test(token)) continue;
    if (ROBLOX_NICK_RE.test(token)) return token;
  }
  return null;
}

function handleWebhook(req, res) {
  if (!keyOk(req)) return res.status(401).json({ ok: false, error: 'chave invalida' });

  const code = String(req.params.roomCode || '').trim().toUpperCase();
  if (!ROOM_RE.test(code)) return res.status(400).json({ ok: false, error: 'roomCode invalido' });

  const payload = req.body && typeof req.body === 'object' ? req.body : {};

  const room = getRoom(code, true);
  if (!room) return res.status(503).json({ ok: false, error: 'limite de salas atingido' });

  const webhookId = findWebhookId(payload);
  if (webhookId) {
    if (room.seenWebhook.has(webhookId)) return res.status(200).json({ ok: true, duplicate: true });
    room.seenWebhook.add(webhookId);
    if (room.seenWebhook.size > 200) {
      room.seenWebhook.delete(room.seenWebhook.values().next().value);
    }
  }

  const message = findMessage(payload, 0);
  const nick = message ? extractNick(message) : null;
  if (!nick) {
    log(`[sala ${code}] webhook sem nick valido (campos: ${Object.keys(payload).join(',') || 'nenhum'})`);
    return res.status(200).json({ ok: true, ignored: true });
  }

  pushEvent(room, nick, 'VIP');
  return res.status(200).json({ ok: true });
}

// ============ APP ============
const app = express();
app.disable('x-powered-by');
app.set('trust proxy', 1);
app.use(express.json({ limit: '50kb' }));
app.use(express.urlencoded({ extended: false, limit: '50kb' }));

app.get('/', (req, res) => {
  res.status(200).type('text/plain').send('Servidor Ponte Roblox Online');
});

app.post('/', handlePoll);
app.post('/poll', handlePoll);

app.get('/webhook/:roomCode', (req, res) => {
  res.status(200).json({ ok: true });
});
app.post('/webhook/:roomCode', handleWebhook);

// JSON quebrado ou corpo grande demais
app.use((err, req, res, next) => {
  if (res.headersSent) return next(err);
  if (req.path === '/' || req.path === '/poll') return fail(res, 'JSON invalido');
  return res.status(400).json({ ok: false, error: 'requisicao invalida' });
});

// ============ LIMPEZA DE SALAS OCIOSAS ============
const sweeper = setInterval(() => {
  const now = Date.now();
  for (const room of Array.from(rooms.values())) {
    if (now - room.lastPoll > IDLE_MS) {
      closeRoom(room, 'sem polling do Roblox ha mais de 3 minutos');
    }
  }
  for (const [code, old] of replaced) {
    if (now - old.lastPoll > IDLE_MS) replaced.delete(code);
  }
}, SWEEP_MS);
sweeper.unref();

// A cada minuto, resume o que chegou de cada live conectada.
const reporter = setInterval(() => {
  for (const room of rooms.values()) {
    const { frames, messages, chats } = room.stats;
    const state = room.conn ? 'conectada' : 'desconectada';
    log(`[sala ${room.code}] @${room.tiktok} ${state}: pacotes=${frames} mensagens=${messages} chats=${chats}`);
  }
}, 60 * 1000);
reporter.unref();

// ============ ESTABILIDADE ============
process.on('unhandledRejection', (reason) => {
  log('unhandledRejection:', reason && reason.message ? reason.message : reason);
});
process.on('uncaughtException', (err) => {
  log('uncaughtException:', err && err.stack ? err.stack : err);
});

const server = app.listen(PORT, '0.0.0.0', () => {
  log(`Servidor Ponte Roblox [${VERSION_TAG}] ouvindo na porta ${PORT}${BRIDGE_KEY ? ' (com chave)' : ' (sem chave)'}`);
  log(SIGN_API_KEY ? 'Chave da Euler Stream carregada' : 'AVISO: SIGN_API_KEY nao definida');
});

function shutdown() {
  log('encerrando...');
  clearInterval(sweeper);
  clearInterval(reporter);
  for (const room of Array.from(rooms.values())) closeRoom(room, 'servidor desligando');
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
