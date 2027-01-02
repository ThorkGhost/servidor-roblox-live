'use strict';

/*
 * Servidor Ponte Roblox
 * ---------------------------------------------------------------------------
 * Liga a Live do TikTok (chat + presentes) e o webhook do LivePix ao jogo Roblox.
 * O Roblox consulta este servidor por polling (POST / ou POST /poll) e recebe
 * os nicks novos para a fila (Comum ou VIP).
 *
 * Contrato com o Roblox (LiveBridge):
 *   Recebe:  { "roomCode": "2QMQ-Y7BJ", "tiktok": "streamer", "cursor": null,
 *              "goal": 15, "goalMid": 50, "goalHigh": 100, "goalGalaxy": 1000,
 *              "votingActive": false, "queue": ["NickNaFila"] }   // queue e opcional
 *   Devolve: { "ok": true, "cursor": "novo_cursor",
 *              "events": [ { "id": "evt_1", "nick": "N", "type": "Comum|VIP|VIP_Raio|VIP_Portal|VIP_Galaxia" },
 *                          { "id": "evt_2", "nick": "Novo", "oldNick": "Antigo", "type": "UpdateNick" } ],
 *              "topLike": { "nick": "N", "count": 10 }, "topGift": null, "topSupremo": null,
 *              "votes": { "approve": 0, "reject": 0 } }
 *
 * Conexao direta por @usuario (ponte-v8):
 *   POST /connect     { "roomCode": "2QMQ-Y7BJ", "tiktokUser": "@streamer" }
 *                     -> { ok: true, tiktokUser, tiktokConnected: true }
 *                     -> { ok: false, error: "Live offline ou usuário não encontrado" }
 *   POST /disconnect  { "roomCode": "2QMQ-Y7BJ" }  -> { ok: true, tiktokConnected: false }
 *   O /poll tambem devolve "tiktokConnected" (true/false) e "tiktokUser".
 *   Sala ligada por /connect nao reconecta sozinha pelo poll: se tiktokConnected
 *   ficar false, o Roblox chama /connect de novo. O campo "tiktok" do /poll passa
 *   a ser opcional (e ignorado nessas salas).
 *
 * YouTube (opcional):
 *   POST /connect { "roomCode": "...", "platform": "youtube", "youtubeInput": "@Canal" }
 *   youtubeInput (ou tiktokUser) aceita @handle, Channel ID (UC...), link do canal,
 *   link da live (watch?v=, youtu.be/, /live/) ou o ID do video.
 *   Sem "platform", ou com "tiktok", nada muda.
 *
 * Colisao de roomCode:
 *   /connect, /poll e /disconnect leem { userId, jobId } (opcionais). Enquanto a sala estiver ativa
 *   (/poll ha menos de 90 s), outro jobId ou outro userId recebe { ok: false, error: "Esse código já está em uso" }.
 *   Servidores antigos, que nao enviam esses campos, continuam funcionando.
 *
 * Trava de vagas (11 no total = 1 do dono + 5 gratuitas + 5 do Passe Criador):
 *   /connect (e a criacao de sala pelo /poll) leem { isOwner, isPriorityVip } (booleanos).
 *   - isOwner === true: sempre entra e nao conta nas 10 vagas publicas.
 *   - Gratuito: entra se freeCount < 5; senao { ok: false, error: "FREE_SLOTS_FULL", freeCount, maxFree, vipCount, maxVip }
 *   - Passe Criador (isPriorityVip): usa vaga VIP, ou uma gratuita livre. Com as 10 ocupadas, derruba a sala
 *     gratuita mais antiga (ela recebe error "KICKED_BY_VIP" no /poll). Se todas forem VIP: "ALL_VIP_FULL"
 *   Antes de contar, salas sem /poll ha mais de 90 s sao removidas.
 *   /connect e /poll devolvem { freeCount, maxFree, vipCount, maxVip }.
 *
 * Checagem rapida de perfil:
 *   GET /check?user=@canal&platform=youtube -> { ok: true, platform: "youtube", nickname, isLive }
 *   GET /check?user=nome   (protegida pela mesma BRIDGE_KEY: ?key=...&user=nome)
 *                     -> { ok: true, username, nickname, isLive }
 *                     -> { ok: false, error: "Perfil não encontrado" }
 *
 * Variaveis de ambiente (todas opcionais):
 *   PORT        porta (o Render define sozinho)
 *   BRIDGE_KEY  se definida, toda chamada precisa de ?key=SUA_CHAVE na URL
 *               (use a mesma URL com ?key=... no Roblox e no webhook do LivePix)
 *   MAX_ROOMS   maximo de salas simultaneas (padrao 20; deixe >= 11 por causa da trava de vagas)
 *   SIGN_API_KEY  chave da Euler Stream (evita o erro 403 "Failed to sign request")
 *   LIVEPIX_CLIENT_ID, LIVEPIX_CLIENT_SECRET
 *               credenciais OAuth2 do LivePix do DONO (so usadas em salas com isOwner).
 *               Os demais enviam livepixClientId/livepixClientSecret no /connect.
 *               Sala sem credenciais: o webhook responde 503.
 */

const crypto = require('crypto');
const express = require('express');
const { TikTokLiveConnection, SignConfig } = require('tiktok-live-connector');
const { EventEmitter } = require('events');

// ============ CONFIGURACAO ============
const PORT = Number(process.env.PORT) || 3000;
const BRIDGE_KEY = process.env.BRIDGE_KEY || '';
const MAX_ROOMS = Number(process.env.MAX_ROOMS) || 20;
const MAX_FREE_ROOMS = 5; // vagas gratuitas
const MAX_VIP_ROOMS = 5; // vagas do Passe Criador; o dono tem +1 sempre reservada (total maximo = 11)
const STALE_ROOM_MS = 90 * 1000; // sala sem /poll ha mais de 90 s e removida antes de checar vagas
const SIGN_API_KEY = String(process.env.SIGN_API_KEY || '').trim();

const LIVEPIX_CLIENT_ID = String(process.env.LIVEPIX_CLIENT_ID || '').trim();
const LIVEPIX_CLIENT_SECRET = String(process.env.LIVEPIX_CLIENT_SECRET || '').trim();
const LIVEPIX_TOKEN_URL = 'https://oauth.livepix.gg/oauth2/token';
const LIVEPIX_API_URL = 'https://api.livepix.gg/v2';
const LIVEPIX_SCOPE = 'messages:read payments:read';
const LIVEPIX_TIMEOUT_MS = 8 * 1000;

// Chave de assinatura da Euler Stream, definida antes de criar qualquer conexao.
if (SIGN_API_KEY) SignConfig.apiKey = SIGN_API_KEY;

const IDLE_MS = 3 * 60 * 1000; // sala sem polling do Roblox por 3 min e encerrada
const SWEEP_MS = 30 * 1000; // frequencia da limpeza de salas ociosas
const NICK_COOLDOWN_MS = 120 * 1000; // cooldown para entrar de novo na fila comum
const REFRESH_COOLDOWN_MS = 30 * 1000; // intervalo entre pedidos de atualizar a skin
const MAX_EVENTS_PER_RESPONSE = 10;
const MAX_BUFFERED_EVENTS = 200;
const MAX_USERS_PER_ROOM = 20000; // curtidas tambem registram usuarios
const MAX_PENDING_VIP = 20;
const DEFAULT_GOAL = 15; // diamantes para VIP
const DEFAULT_GOAL_MID = 50; // VIP_Raio
const DEFAULT_GOAL_HIGH = 100; // VIP_Portal
const DEFAULT_GOAL_GALAXY = 1000; // VIP_Galaxia
// Valor minimo em reais de cada nivel no LivePix, do maior para o menor.
const PIX_TIERS = [
  [20, 'VIP_Galaxia'],
  [10, 'VIP_Portal'],
  [5, 'VIP_Raio'],
  [1, 'VIP'],
];
const APPROVE_WORDS = new Set(['aprova', 'sim', 's', 'w', '10', 'up', 'ceu', 'céu', 'top', 'passa', 'linda', 'gostei', 'fica', 'salva']);
const REJECT_WORDS = new Set(['reprova', 'nao', 'não', 'n', 'l', '0', 'down', 'inferno', 'ban', 'fora', 'elimina', 'explode', 'sai', 'feia']);
// Modo sem prefixo: palavras comuns do chat que nunca viram nick (a votacao tambem e ignorada).
const NO_PREFIX_IGNORE = new Set([
  'oi', 'oii', 'oiie', 'ola', 'salve', 'sim', 'nao', 'aprova', 'reprova', 'top', 'legal', 'bom', 'boa',
  'eu', 'participar', 'nick', 'live', 'jogo', 'manda', 'aff', 'kkk', 'rs', 'opa', 'eae', 'eai',
  'bora', 'vai', 'vlw', 'valeu', 'obrigado', 'obrigada',
]);
const MAX_GOAL = 1000000;
const RETRY_MIN_MS = 10 * 1000;
const RETRY_MAX_MS = 60 * 1000;
const CONNECT_TIMEOUT_MS = 20 * 1000; // /connect nunca fica pendurado esperando o TikTok
const CHECK_TIMEOUT_MS = 5 * 1000; // /check responde rapido: no maximo 5s
const CONN_IDLE_MS = 2 * 60 * 1000; // conexao TikTok sem poll do Roblox por 2 min e liberada
const CONN_SWEEP_MS = 60 * 1000; // frequencia da limpeza de conexoes ociosas
const OFFLINE_MSG = 'Live offline ou usuário não encontrado';
const NOT_FOUND_MSG = 'Perfil não encontrado';
const ROOM_IN_USE_MSG = 'Esse código já está em uso';
const HANDLE_IN_USE_MSG = 'Essa live já está conectada em outro servidor';

const ROOM_RE = /^[A-Z0-9]{4}-[A-Z0-9]{4}$/;
const TIKTOK_RE = /^[A-Za-z0-9_.]{1,40}$/;
const ROBLOX_NICK_RE = /^[A-Za-z0-9_]{3,20}$/;
// Comando explicito no INICIO da mensagem: "!nick Nome", "/nick Nome", ".nick Nome", "nick Nome" ou "nick:Nome".
const NICK_CMD_RE = /^[!./]?nick(?:\s*:|\s)\s*(.*)$/is;
// Comando curto: a mensagem inteira e "!Nome", ".Nome" ou "/Nome".
const SHORT_NICK_CMD_RE = /^[!./]([^\s]+)$/;
// Comandos remotos: so este @ (comparacao estrita).
const CREATOR_ID = 'thorkghost_oficial';
const INFLUENCER_RE = /^[!./]influencer\s+@?([A-Za-z0-9_]{3,20})$/i;
const INFLUENCER_ANY_RE = /^[!./]influencer(?:\s|$)/i;
// "!Nome tier" (o tier e conferido sem acentos em CREATOR_TIERS).
const TIER_CMD_RE = /^[!./]([A-Za-z0-9_]{3,20})\s+(\S+)$/;
const CREATOR_TIERS = new Map([
  ['estrela', 'VIP'],
  ['cometa', 'VIP_Raio'],
  ['eclipse', 'VIP_Portal'],
  ['galaxia', 'VIP_Galaxia'],
]);
const MAX_LIVEPIX_TOKENS = 100;
const VERSION_TAG = 'ponte-v12';
const FOLLOW_MIN_GAP_MS = 3 * 1000; // no maximo 1 evento de follow a cada 3 s por sala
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

// Chave so do webhook de uma sala: os Hosts nao precisam conhecer a BRIDGE_KEY.
function webhookToken(code) {
  return crypto.createHmac('sha256', BRIDGE_KEY || 'sem-chave').update(`webhook:${code}`).digest('hex').slice(0, 32);
}

function safeDisconnect(conn) {
  if (!conn) return;
  if (conn instanceof LiveChat) {
    stopYouTube(conn);
    return;
  }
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
 *   code, tiktok, goals, lastPoll, queue, votingActive, votes, supremo,
 *   isOwner, isPriorityVip, joinedAt,
 *   conn, connecting, connGen, nextRetryAt, retryDelay,
 *   seq, events: [ { seq, id, nick, type, oldNick? } ],
 *   users: Map<uniqueId, { robloxNick, progress, tier, pendingVip, hasVip,
 *                          lastCommonAt, lastEntryAt, likes, gifts }>,
 *   seenWebhook: Set<string>, pendingWebhook: Set<string>
 * }
 */
const rooms = new Map();
// Salas substituidas por outra no mesmo @: roomCode -> { handle, lastPoll }
const replaced = new Map();
// Salas derrubadas por um VIP: roomCode -> { reason, lastPoll } (o /poll delas recebe o motivo)
const kicked = new Map();

function createRoom(code) {
  return {
    code,
    tiktok: null, // no YouTube guarda a chave interna "yt:<id>"
    platform: 'tiktok',
    yt: null, // { type: 'channelId' | 'liveId', id, label }
    ytSeen: new Set(), // IDs de mensagens do YouTube ja processadas
    userId: '', // UserId do Roblox de quem ligou
    jobId: '', // JobId do servidor Roblox que ligou
    dual: false, // so o dono: TikTok (conn) + YouTube (ytConn) juntos
    ytConn: null,
    ytConnecting: false,
    ytGen: 0,
    ytRetryAt: 0,
    goals: {
      low: DEFAULT_GOAL,
      mid: DEFAULT_GOAL_MID,
      high: DEFAULT_GOAL_HIGH,
      galaxy: DEFAULT_GOAL_GALAXY,
    },
    queue: null, // nicks na fila, quando o Roblox informa
    votingActive: false,
    allowNoPrefix: false, // o Roblox liga pelo /poll: nick sem comando
    votes: new Map(), // usuario do TikTok -> 'approve' | 'reject'
    raffleActive: false, // Sorteio do Chat aberto (o Roblox liga pelo /poll)
    raffleEntries: new Map(), // viewerId -> { viewerId, displayName, robloxNick }
    supremo: new Map(), // nick em minusculas -> { nick, count }
    userNicks: new Map(), // @ do TikTok (minusculo) -> nick do Roblox
    lastPoll: Date.now(),
    isOwner: false, // sala do dono: fora das 10 vagas publicas
    isPriorityVip: false, // VIP pode tomar a vaga de uma sala publica comum
    joinedAt: Date.now(), // desempata quem e a sala publica mais antiga
    slot: null, // 'free' ou 'vip': vaga publica ocupada
    conn: null,
    connecting: false,
    connGen: 0,
    nextRetryAt: 0,
    retryDelay: RETRY_MIN_MS,
    // Parte do relogio para o cursor continuar crescendo mesmo se o servidor reiniciar.
    seq: Date.now(),
    events: [],
    users: new Map(),
    lpClientId: '', // credenciais LivePix desta sala
    lpClientSecret: '',
    lpFromEnv: false, // true quando vieram das variaveis do dono
    seenWebhook: new Set(),
    pendingPix: [], // Live Pix sem nick com prefixo: { id, value }, aguardando correcao do dono
    pendingWebhook: new Set(), // IDs do LivePix sendo consultados agora
    stats: { frames: 0, messages: 0, chats: 0 },
    follow: { lastAt: 0, pending: null, timer: null }, // limite de 1 follow a cada 3 s
    closed: false,
    mode: null, // 'direct' quando ligada por POST /connect (o poll nao reconecta)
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

function clearFollow(room) {
  if (room.follow.timer) clearTimeout(room.follow.timer);
  room.follow.timer = null;
  room.follow.pending = null;
}

function closeRoom(room, reason) {
  room.closed = true;
  clearFollow(room);
  room.connGen += 1;
  safeDisconnect(room.conn);
  room.conn = null;
  room.connecting = false;
  dropExtraYouTube(room);
  rooms.delete(room.code);
  log(`[sala ${room.code}] encerrada (${reason}). Salas ativas: ${rooms.size}`);
}

// Libera so a conexao com o TikTok (a sala e o ranking continuam).
function dropExtraYouTube(room) {
  room.ytGen += 1;
  safeDisconnect(room.ytConn);
  room.ytConn = null;
  room.ytConnecting = false;
}

function dropConnection(room) {
  dropExtraYouTube(room);
  dropPrimary(room);
}

function dropPrimary(room) {
  clearFollow(room);
  room.connGen += 1; // invalida qualquer conexao em andamento
  safeDisconnect(room.conn);
  room.conn = null;
  room.connecting = false;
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

// ============ COLISAO DE ROOMCODE ============
// Mesma normalizacao para o que e salvo na sala e o que chega no corpo ('' = nao enviado).
function readUserId(body) {
  return String(body.userId || '').slice(0, 20);
}

function readJobId(body) {
  return String(body.jobId || '').slice(0, 100);
}

// A sala esta ativa e pertence a outro servidor ou a outra conta Roblox?
function roomConflict(room, body) {
  if (!room || Date.now() - room.lastPoll >= STALE_ROOM_MS) return false;
  const jobId = readJobId(body);
  if (jobId && room.jobId && jobId !== room.jobId) return true;
  const userId = readUserId(body);
  return Boolean(userId && room.userId && userId !== room.userId);
}

// O mesmo @ ja esta ligado e ativo por OUTRA conta Roblox? O dono do jogo sempre pode assumir.
function handleTaken(code, handleKey, body) {
  if (!handleKey || body.isOwner === true) return false;
  const userId = readUserId(body);
  for (const other of rooms.values()) {
    if (other.code === code || !other.everConnected || !other.tiktok) continue;
    if (other.tiktok.toLowerCase() !== handleKey) continue;
    if (Date.now() - other.lastPoll >= STALE_ROOM_MS) continue;
    if (!userId || other.userId !== userId) return true;
  }
  return false;
}

// ============ TRAVA DE VAGAS (1 dono + 5 gratuitas + 5 Passe Criador) ============
// Remove salas sem /poll ha mais de 90 s. A sala que esta consultando agora (exceptCode) nunca e removida aqui.
function pruneStaleRooms(exceptCode) {
  const now = Date.now();
  for (const room of Array.from(rooms.values())) {
    if (room.code === exceptCode) continue;
    if (now - room.lastPoll > STALE_ROOM_MS) closeRoom(room, 'sem /poll ha mais de 90 segundos');
  }
}

// Conta as vagas publicas ocupadas. Sala sem vaga definida (criada pelo webhook) conta como gratuita.
function slotCounts(list = Array.from(rooms.values())) {
  let freeCount = 0;
  let vipCount = 0;
  for (const room of list) {
    if (room.isOwner) continue;
    if (room.slot === 'vip') vipCount += 1;
    else freeCount += 1;
  }
  return { freeCount, maxFree: MAX_FREE_ROOMS, vipCount, maxVip: MAX_VIP_ROOMS };
}

// Decide se a sala `code` pode entrar. Devolve { ok: true, slot } ou { ok: false, body } (body = JSON da resposta).
// handleKey (minusculo) = @ do TikTok: salas antigas no mesmo @ serao substituidas, entao nao ocupam vaga.
function admitRoom(code, handleKey, isOwner, isPriorityVip) {
  pruneStaleRooms(code);

  if (isOwner) { // o dono sempre entra e nao conta nas vagas publicas
    kicked.delete(code);
    return { ok: true, slot: null };
  }

  const publicRooms = [];
  for (const other of rooms.values()) {
    if (other.isOwner || other.code === code) continue;
    if (handleKey && other.tiktok && other.tiktok.toLowerCase() === handleKey) continue;
    publicRooms.push(other);
  }
  const counts = slotCounts(publicRooms);
  const admit = (slot) => {
    kicked.delete(code);
    return { ok: true, slot };
  };

  if (isPriorityVip && counts.vipCount < MAX_VIP_ROOMS) return admit('vip');
  if (counts.freeCount < MAX_FREE_ROOMS) return admit('free');
  if (!isPriorityVip) {
    return { ok: false, body: { ok: false, error: 'FREE_SLOTS_FULL', ...counts } };
  }

  // Passe Criador com as 10 vagas ocupadas: derruba a sala gratuita mais antiga.
  let victim = null;
  for (const other of publicRooms) {
    if (other.isPriorityVip) continue;
    if (!victim || other.joinedAt < victim.joinedAt) victim = other;
  }
  if (!victim) return { ok: false, body: { ok: false, error: 'ALL_VIP_FULL', ...counts } };

  const slot = victim.slot === 'vip' ? 'vip' : 'free';
  kicked.set(victim.code, { reason: 'KICKED_BY_VIP', lastPoll: Date.now() });
  closeRoom(victim, `KICKED_BY_VIP: vaga cedida para ${code}`);
  return admit(slot);
}

function pushEvent(room, nick, type, extra) {
  room.seq += 1;
  room.events.push({ seq: room.seq, id: `evt_${room.seq}`, nick, type, ...extra });
  if (room.events.length > MAX_BUFFERED_EVENTS) {
    room.events.splice(0, room.events.length - MAX_BUFFERED_EVENTS);
  }
  log(`[sala ${room.code}] evento ${type}: ${extra && extra.oldNick ? `${extra.oldNick} -> ` : ''}${nick}`);
}

function getUser(room, uniqueId) {
  const key = String(uniqueId || '').toLowerCase();
  if (!key) return null;
  let user = room.users.get(key);
  if (!user) {
    if (room.users.size >= MAX_USERS_PER_ROOM) return null;
    user = {
      viewerId: String(uniqueId),
      robloxNick: null,
      progress: 0, // diamantes acumulados no ciclo atual
      tier: 0, // maior tier ja concedido no ciclo: 0, 1 (VIP), 2 (Raio) ou 3 (Portal)
      pendingVip: [], // tipos VIP aguardando o !nick
      hasVip: false,
      lastCommonAt: 0,
      lastEntryAt: 0,
      likes: 0,
      gifts: 0,
    };
    room.users.set(key, user);
  }
  return user;
}

/*
 * Cada tier cruzado gera uma entrada (15 VIP, 50 VIP_Raio, 100 VIP_Portal,
 * 1000 VIP_Galaxia). Um presente grande gera so o tier mais alto alcancado. Ao
 * chegar na Galaxia, desconta a meta e o ciclo recomeca com o que sobrou.
 * Retorna quantas entradas foram para a fila.
 */
function settleUser(room, user) {
  const { low, mid, high, galaxy } = room.goals;
  while (user.pendingVip.length < MAX_PENDING_VIP) {
    if (user.progress >= galaxy) {
      user.pendingVip.push('VIP_Galaxia');
      user.progress -= galaxy;
      user.tier = 0;
      continue;
    }
    const reached = user.progress >= high ? 3 : user.progress >= mid ? 2 : user.progress >= low ? 1 : 0;
    if (reached > user.tier) {
      user.pendingVip.push(['VIP', 'VIP_Raio', 'VIP_Portal'][reached - 1]);
      user.tier = reached;
    }
    break;
  }
  if (user.pendingVip.length > 0) user.hasVip = true;

  let delivered = 0;
  if (user.robloxNick) {
    while (user.pendingVip.length > 0) {
      pushEvent(room, user.robloxNick, user.pendingVip.shift());
      user.lastEntryAt = Date.now();
      delivered += 1;
    }
  }
  return delivered;
}

// O espectador ainda esta esperando a vez?
function isWaiting(room, user) {
  const nick = user.robloxNick.toLowerCase();
  // Evento que o Roblox ainda nao confirmou.
  if (room.events.some((ev) => ev.type !== 'grant_influencer' && ev.type !== 'raffle_entry' && ev.nick.toLowerCase() === nick)) return true;
  // Com a fila informada pelo Roblox, ela decide.
  if (room.queue) return room.queue.has(nick);
  // Sem a fila, considera esperando por 2 minutos depois da entrada.
  return Date.now() - user.lastEntryAt < NICK_COOLDOWN_MS;
}

// ============ RANKING ============
function topOf(totals) {
  let best = null;
  for (const entry of totals.values()) {
    if (entry.count > 0 && (!best || entry.count > best.count)) best = entry;
  }
  return best ? { nick: best.nick, count: best.count } : null;
}

// Soma por nick o que cada conta do TikTok vinculada a ele fez.
function topByNick(room, field) {
  const totals = new Map();
  for (const user of room.users.values()) {
    if (!user.robloxNick || !user[field]) continue;
    const key = user.robloxNick.toLowerCase();
    const entry = totals.get(key) || { nick: user.robloxNick, count: 0 };
    entry.count += user[field];
    totals.set(key, entry);
  }
  return topOf(totals);
}

// Ranking completo, do maior para o menor. Cada item: { user, tiktokUser, points }
// (user = nick do Roblox, se informado; senao o @ do TikTok). "nick"/"count" sao aliases.
function buildRanking(room, field, withPix) {
  const map = new Map();
  const add = (key, user, tiktokUser, points, best) => {
    let e = map.get(key);
    if (!e) {
      e = { user, tiktokUser, points: 0, best: 0 };
      map.set(key, e);
    }
    e.points += points;
    if (best > e.best) {
      e.best = best;
      e.tiktokUser = tiktokUser;
    }
  };
  for (const u of room.users.values()) {
    const points = u[field] || 0;
    if (points <= 0) continue;
    const viewerId = u.viewerId || '';
    const nick = u.robloxNick || room.userNicks.get(viewerId.toLowerCase()) || null;
    add((nick || viewerId).toLowerCase(), nick || u.displayName || viewerId, viewerId, points, points);
  }
  if (withPix) {
    for (const [key, p] of room.supremo) {
      if (p.count > 0) add(key, p.nick, p.nick, p.count, 0);
    }
  }
  return Array.from(map.values())
    .sort((a, b) => b.points - a.points)
    .slice(0, 10)
    .map((e) => ({ user: e.user, tiktokUser: e.tiktokUser, points: e.points, nick: e.user, count: e.points }));
}

// ============ VOTACAO ============
// So conta se o comentario inteiro for a palavra ("sim!!" vale, "acho que sim" nao).
function countVote(room, id, text) {
  if (!room.votingActive || !id) return;
  const word = text.toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
  const vote = APPROVE_WORDS.has(word) ? 'approve' : REJECT_WORDS.has(word) ? 'reject' : null;
  const key = String(id).toLowerCase();
  if (vote && !room.votes.has(key)) room.votes.set(key, vote); // vale o primeiro voto
}

function tallyVotes(room) {
  const tally = { approve: 0, reject: 0 };
  for (const vote of room.votes.values()) tally[vote] += 1;
  return tally;
}

// Extrai a primeira palavra valida (3 a 20 letras, numeros ou _) depois do comando.
function parseNickCommand(text) {
  const msg = String(text || '').trim();
  const m = NICK_CMD_RE.exec(msg);
  if (!m) {
    const token = SHORT_NICK_CMD_RE.exec(msg)?.[1];
    // "!nick" sozinho nao vira o nick "nick".
    if (token && ROBLOX_NICK_RE.test(token) && token.toLowerCase() !== 'nick') return { isCmd: true, nick: token };
    return { isCmd: false, nick: null };
  }
  for (const raw of m[1].split(/\s+/)) {
    const token = raw.replace(/^[^A-Za-z0-9_]+|[^A-Za-z0-9_]+$/g, '');
    if (ROBLOX_NICK_RE.test(token)) return { isCmd: true, nick: token };
  }
  return { isCmd: true, nick: null };
}

// Modo sem prefixo: a mensagem inteira precisa ser uma unica palavra que pareca um nick.
function parseBareNick(text) {
  const word = String(text || '').trim();
  if (!ROBLOX_NICK_RE.test(word)) return null;
  const lower = word.toLowerCase();
  if (NO_PREFIX_IGNORE.has(lower) || APPROVE_WORDS.has(lower) || REJECT_WORDS.has(lower)) return null;
  if (/^(\d+|k+|(rs)+|(ha)+h?)$/.test(lower)) return null; // numeros e risadas
  return word;
}

// ============ SORTEIO DO CHAT ============
// "!eu", ".eu", "/eu" ou "participar" no inicio da mensagem (conferido sem acentos e em minusculas).
const RAFFLE_CMD_RE = /^(?:[!./]eu|participar)(?![a-z0-9_])/;
// Palavras que podem vir depois do comando e nao sao nick.
const RAFFLE_IGNORE = new Set(['quero', 'sorteio', 'tambem', 'por', 'favor', 'pfv', 'pls']);

// Devolve true se a mensagem era um pedido de inscricao com o sorteio aberto.
function tryRaffleEntry(room, data, text) {
  if (!room.raffleActive) return false;
  const command = String(text || '').trim().normalize('NFC');
  const plain = command.normalize('NFD').replace(/\p{M}/gu, '').toLowerCase();
  if (!RAFFLE_CMD_RE.test(plain)) return false;

  const viewerId = String(senderId(data) || '');
  if (!viewerId || room.raffleEntries.has(viewerId)) return true; // uma inscricao por rodada
  const user = getUser(room, viewerId);
  if (!user) return true;

  // So a palavra logo depois do comando pode ser o nick.
  const word = command
    .replace(/^[!./]?\p{L}+[\s:,;.!?@-]*/u, '')
    .split(/\s+/)[0]
    .replace(/[.,;:!?]+$/, '');
  const typed = ROBLOX_NICK_RE.test(word) && !NO_PREFIX_IGNORE.has(word.toLowerCase())
    && !RAFFLE_IGNORE.has(word.toLowerCase()) ? word : '';
  const robloxNick = typed || user.robloxNick || '';
  const displayName = String((data.user && data.user.nickname) || user.displayName || viewerId).slice(0, 60);

  const entry = { viewerId, displayName, robloxNick };
  room.raffleEntries.set(viewerId, entry);
  pushEvent(room, robloxNick, 'raffle_entry', entry);
  return true;
}

// ============ TIKTOK ============
// O @ de quem enviou (na versao 2.x vem em data.user.displayId).
function senderId(data) {
  const user = (data && data.user) || {};
  return user.displayId || user.uniqueId || (data && data.uniqueId) || user.id;
}

function onChat(room, data) {
  const msg = String(data?.comment || data?.text || '').trim();

  // NFKC converte o "！" de alguns teclados em "!"; remove tambem caracteres invisiveis.
  const text = String(msg || (data && data.content) || '')
    .normalize('NFKC')
    .replace(/[\u200B-\u200F\u2060\uFEFF]/g, '');

  countVote(room, senderId(data), text);

  room.stats.chats += 1;
  if (room.stats.chats <= CHAT_SAMPLE) {
    console.log(`[chat] @${senderId(data)}: ${JSON.stringify(text)}`);
  }

  if (tryRaffleEntry(room, data, text)) return; // inscricao no sorteio nao mexe na fila

  const command = text.trim();
  const isCreator = String(senderId(data) || '').toLowerCase() === CREATOR_ID;

  // Comandos remotos do criador. De qualquer outra pessoa sao ignorados (nao viram nick).
  const plain = command.normalize('NFD').replace(/\p{M}/gu, '').toLowerCase();
  const simple = /^[!./](aprovar|reprovar|pular|festa|chuva|gigante|mini|anao|dancar|voar|explodir|terremoto|gravidade|sorteio)$/.exec(plain)?.[1];
  const vipMatch = /^[!./]vip\s+@?([A-Za-z0-9_]{3,20})$/i.exec(command);
  // O texto do anuncio sai como foi digitado (com acentos).
  const announceMatch = /^[!./]an(?:u|ú)ncio(?:\s+(.*))?$/isu.exec(command.normalize('NFC'));
  if (simple || vipMatch || announceMatch || /^[!./]vip$/.test(plain)) {
    if (!isCreator) return;
    let extra = null;
    if (simple) {
      const cmds = {
        aprovar: 'approve', reprovar: 'reject', pular: 'skip', festa: 'party', chuva: 'party',
        gigante: 'giant', mini: 'mini', anao: 'mini', dancar: 'dance', voar: 'launch',
        explodir: 'launch', terremoto: 'quake', gravidade: 'gravity', sorteio: 'raffle',
      };
      extra = { cmd: cmds[simple] };
    } else if (vipMatch) {
      extra = { cmd: 'give_vip', target: vipMatch[1] };
    } else if (announceMatch) {
      // Array.from conta emojis como um caractere e nao corta no meio.
      const message = Array.from((announceMatch[1] || '').trim()).slice(0, 120).join('');
      if (message) extra = { cmd: 'announce', message };
    }
    // nick vazio: o evento nao e uma entrada na fila.
    if (extra) pushEvent(room, '', 'creator_cmd', { ...extra, fromCreator: CREATOR_ID });
    return;
  }

  // !influencer: exclusivo do criador; de qualquer outra pessoa e ignorado.
  if (INFLUENCER_ANY_RE.test(command)) {
    const target = isCreator ? INFLUENCER_RE.exec(command)?.[1] : null;
    if (target) {
      pushEvent(room, target, 'grant_influencer', { targetRobloxNick: target, fromCreator: CREATOR_ID });
    }
    return;
  }

  // "!Nome tier": o criador ganha entrada prioritaria; para os demais o tier e ignorado.
  let tierNick = null;
  const tierMatch = TIER_CMD_RE.exec(command);
  if (tierMatch && tierMatch[1].toLowerCase() !== 'nick') {
    const word = tierMatch[2].normalize('NFD').replace(/\p{M}/gu, '').toLowerCase();
    const tier = CREATOR_TIERS.get(word);
    if (tier) {
      if (isCreator) {
        pushEvent(room, tierMatch[1], tier, { value: 0, priority: true, fromCreator: CREATOR_ID });
        return;
      }
      tierNick = tierMatch[1];
    }
  }

  // Comando explicito (!Nome, .Nome, /Nome, !nick Nome, nick Nome ou nick:Nome) tem prioridade.
  const cmd = tierNick ? { isCmd: true, nick: tierNick } : parseNickCommand(text);
  const bareNick = !cmd.isCmd && room.allowNoPrefix ? parseBareNick(text) : null;
  if (!cmd.isCmd && !bareNick) return;
  const nick = bareNick || cmd.nick;
  if (!nick) {
    console.log(`[!nick ignorado] nick invalido: ${JSON.stringify(text)}`);
    return;
  }

  const viewerId = String(senderId(data) || '');
  const user = getUser(room, viewerId);
  if (!user) {
    console.log(`[!nick ignorado] usuario nao identificado (nick ${nick})`);
    return;
  }

  const now = Date.now();
  const oldNick = user.robloxNick;

  // Sem prefixo nunca troca o nick de quem esta na fila ou ja apoiou: para trocar, use !nick.
  if (bareNick && oldNick && oldNick.toLowerCase() !== nick.toLowerCase()
    && (user.gifts > 0 || user.hasVip || isWaiting(room, user))) return;

  // Nick diferente de quem ja esta na fila ou ja mandou presente: troca na hora, sem cooldown.
  if (oldNick && oldNick.toLowerCase() !== nick.toLowerCase() && (isWaiting(room, user) || user.gifts > 0)) {
    console.log(`[!nick] @${viewerId} trocou ${oldNick} -> ${nick}`);
    user.robloxNick = nick;
    room.userNicks.set(viewerId.toLowerCase(), nick);
    if (room.queue && room.queue.delete(oldNick.toLowerCase())) room.queue.add(nick.toLowerCase());
    // Rankings: likes e presentes seguem user.robloxNick; o LivePix (por nick) migra junto.
    const oldKey = oldNick.toLowerCase();
    const moved = room.supremo.get(oldKey);
    if (moved) {
      room.supremo.delete(oldKey);
      const target = room.supremo.get(nick.toLowerCase()) || { nick, count: 0 };
      target.count += moved.count;
      room.supremo.set(nick.toLowerCase(), target);
    }
    pushEvent(room, nick, 'UpdateNick', { oldNick, newNick: nick, viewerId });
    return;
  }
  // Mesmo nick de quem ainda espera: pede ao jogo para atualizar a skin, sem mexer na posicao.
  if (oldNick && oldNick.toLowerCase() === nick.toLowerCase() && isWaiting(room, user)) {
    if (now - (user.lastRefreshAt || 0) >= REFRESH_COOLDOWN_MS) {
      user.lastRefreshAt = now;
      pushEvent(room, nick, 'refreshskin');
    }
    return;
  }

  // Nova entrada: VIPs e o dono da live nao tem cooldown.
  const isStreamer = viewerId.toLowerCase() === String(room.tiktok).toLowerCase();
  if (!isStreamer && !user.hasVip && now - user.lastCommonAt < NICK_COOLDOWN_MS) {
    // Mesmo nick repetido no cooldown: vira pedido de atualizar a skin.
    if (oldNick && oldNick.toLowerCase() === nick.toLowerCase() && now - (user.lastRefreshAt || 0) >= REFRESH_COOLDOWN_MS) {
      user.lastRefreshAt = now;
      pushEvent(room, nick, 'refreshskin');
      return;
    }
    console.log(`[!nick ignorado] @${viewerId} em cooldown de 2 min (nick ${nick})`);
    return;
  }

  console.log(`[!nick] @${viewerId} -> ${nick}`);
  user.robloxNick = nick;
  room.userNicks.set(viewerId.toLowerCase(), nick);

  // Se havia credito VIP pendente, ele dispara agora e substitui a entrada comum.
  if (settleUser(room, user) === 0) {
    pushEvent(room, nick, 'Comum');
    user.lastCommonAt = now;
    user.lastEntryAt = now;
  }
}

function onGift(room, data) {
  if (!data) return;
  // v2.x traz os detalhes em giftDetails; versoes antigas em gift / extendedGiftInfo.
  const details = data.giftDetails || data.gift || data.extendedGiftInfo || {};
  const giftType = Number(data.giftType !== undefined ? data.giftType : details.giftType !== undefined ? details.giftType : details.type);
  // Presente em sequencia (rosas etc.): so conta quando a sequencia termina.
  if (giftType === 1 && !data.repeatEnd) return;

  const unit = Number(data.diamondCount || details.diamondCount || details.diamond_count || 0);
  const coins = unit * (Number(data.repeatCount) || 1);
  if (!Number.isFinite(coins) || coins <= 0) {
    console.log(`[presente ignorado] sem valor em diamantes (giftId ${data.giftId})`);
    return;
  }

  const user = getUser(room, senderId(data));
  if (!user) return;

  console.log(
    `[presente] @${senderId(data)}: ${details.giftName || details.name || data.giftName || data.giftId} = ${coins} diamantes` +
      ` | nick: ${user.robloxNick || '(ainda sem !nick)'}`
  );
  user.gifts += coins;
  user.progress += coins;
  settleUser(room, user);
}

function onLike(room, data) {
  const count = Number(data && (data.likeCount || data.count)) || 1;
  if (!Number.isFinite(count) || count <= 0) return;
  const user = getUser(room, senderId(data));
  if (user) user.likes += count;
}

// Evento "social": so segue (follow). Guarda apenas o nome mais recente; sem lista, sem Map.
function emitFollow(room, name) {
  room.follow.lastAt = Date.now();
  pushEvent(room, name, 'follow', { user: name });
}

function onSocial(room, data) {
  if (!data) return;
  const kind = String(data.displayType || '').toLowerCase();
  const label = String(data.label || '').toLowerCase();
  const isFollowText = [kind, label].some((t) => t.includes('follow') || t.includes('segu'));
  if (!isFollowText && Number(data.action) !== 1) return;

  const u = data.user || {};
  const name = String(u.nickname || u.uniqueId || data.uniqueId || data.nickname || 'Alguém').slice(0, 40);
  const f = room.follow;
  const wait = f.lastAt + FOLLOW_MIN_GAP_MS - Date.now();

  if (wait <= 0 && !f.timer) {
    emitFollow(room, name);
    return;
  }
  f.pending = name; // varios juntos: fica so o mais recente
  if (!f.timer) {
    f.timer = setTimeout(() => {
      f.timer = null;
      const last = f.pending;
      f.pending = null;
      if (last && !room.closed) emitFollow(room, last);
    }, Math.max(wait, 0));
    if (f.timer.unref) f.timer.unref();
  }
}

// Devolve { ok: true } ou { ok: false, error }. Nunca lanca excecao.
async function connectRoom(room) {
  const handle = room.tiktok;
  if (!handle) return { ok: false, error: 'sem usuario' };
  if (room.platform === 'youtube') return connectYouTube(room);
  if (SIGN_API_KEY) SignConfig.apiKey = SIGN_API_KEY; // sempre antes de conectar
  room.connecting = true;
  room.connGen += 1;
  const gen = room.connGen;

  const conn = new TikTokLiveConnection(handle, {
    processInitialData: false,
    enableExtendedGiftInfo: true,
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
    const uniqueId = senderId(data), comment = String(data?.comment || data?.text || data?.content || '');
    console.log(`[chat] ${uniqueId}: "${comment}"`);
    if (current()) onChat(room, data);
  });
  conn.on('gift', (data) => {
    if (current()) onGift(room, data);
  });
  conn.on('like', (data) => {
    if (current()) onLike(room, data);
  });
  // A biblioteca 2.x entrega o "seguiu" no evento 'follow' (ele NAO passa pelo 'social').
  conn.on('follow', (data) => {
    if (current()) onSocial(room, { ...data, displayType: 'follow' });
  });
  conn.on('social', (data) => {
    if (current()) onSocial(room, data);
  });
  conn.on('streamEnd', () => {
    if (!current()) return;
    log(`[sala ${room.code}] live de @${handle} terminou`);
    dropPrimary(room); // marca offline e libera a conexao (o YouTube extra continua)
    if (room.mode !== 'direct') room.nextRetryAt = Date.now() + RETRY_MAX_MS;
  });
  conn.on('error', (err) => {
    if (current()) log(`[sala ${room.code}] erro TikTok @${handle}:`, err && (err.info || err.message) ? err.info || err.message : 'erro desconhecido');
  });
  conn.on('disconnected', () => {
    if (!current()) return;
    log(`[sala ${room.code}] TikTok @${handle} desconectou`);
    room.conn = null;
    room.nextRetryAt = Date.now() + 5000;
  });

  let timer = null;
  try {
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('tempo esgotado ao conectar')), CONNECT_TIMEOUT_MS);
    });
    await Promise.race([conn.connect(), timeout]);
    if (!current()) {
      safeDisconnect(conn);
      return { ok: false, error: 'conexao substituida' };
    }
    room.conn = conn;
    room.everConnected = true;
    room.retryDelay = RETRY_MIN_MS;
    log(`[sala ${room.code}] conectado na live de @${handle}`);
    return { ok: true };
  } catch (err) {
    safeDisconnect(conn);
    const message = err && err.message ? err.message : String(err);
    if (current()) {
      room.nextRetryAt = Date.now() + room.retryDelay;
      room.retryDelay = Math.min(room.retryDelay * 2, RETRY_MAX_MS);
      log(`[sala ${room.code}] nao conectou em @${handle}: ${message}`);
    }
    return { ok: false, error: message };
  } finally {
    clearTimeout(timer);
    if (room.connGen === gen) room.connecting = false;
  }
}

// ============ YOUTUBE ============
const YT_CHANNEL_RE = /^UC[A-Za-z0-9_-]{22}$/;
const YT_VIDEO_RE = /^[A-Za-z0-9_-]{11}$/;
const YT_HANDLE_RE = /^[\p{L}\p{M}\p{N}_.\-·]{3,100}$/u;
const YT_MAX_SEEN = 2000;
const YT_MAX_ERRORS = 15; // erros seguidos (um por segundo) ate considerar a live encerrada
const YT_HISTORY_MARGIN_MS = 5 * 1000; // ignora mensagens anteriores a conexao

function stopYouTube(liveChat) {
  try {
    liveChat.removeAllListeners();
    liveChat.on('error', () => {});
    liveChat.stop();
  } catch (err) {
    // ignora: o chat ja pode estar parado
  }
}

// Entende o que foi digitado. Devolve { liveId }, { channelId }, { path } (pagina do canal) ou null.
function parseYouTubeInput(value) {
  const input = String(value || '').trim().slice(0, 300);
  if (!input) return null;
  if (YT_CHANNEL_RE.test(input)) return { channelId: input };

  if (/^(https?:\/\/)?((www|m)\.)?(youtube\.com|youtu\.be)\//i.test(input)) {
    let url;
    let parts;
    try {
      url = new URL(/^https?:/i.test(input) ? input : `https://${input}`);
      parts = url.pathname.split('/').filter(Boolean).map(decodeURIComponent);
    } catch (err) {
      return null;
    }
    const [first = '', second = ''] = parts;
    const video = (id) => (YT_VIDEO_RE.test(id || '') ? { liveId: id } : null);
    if (url.hostname.toLowerCase().endsWith('youtu.be')) return video(first);
    if (first === 'watch') return video(url.searchParams.get('v'));
    if (first === 'live' || first === 'shorts') return video(second);
    if (first === 'channel') return YT_CHANNEL_RE.test(second) ? { channelId: second } : null;
    if (first === 'c' || first === 'user') {
      return YT_HANDLE_RE.test(second) ? { path: `${first}/${encodeURIComponent(second)}` } : null;
    }
    const handle = first.replace(/^@/, '');
    return first.startsWith('@') && YT_HANDLE_RE.test(handle) ? { path: `@${encodeURIComponent(handle)}` } : null;
  }

  // Sem "@", 11 caracteres sao tratados como ID de video.
  if (YT_VIDEO_RE.test(input)) return { liveId: input };
  const handle = input.replace(/^@+/, '');
  return YT_HANDLE_RE.test(handle) ? { path: `@${encodeURIComponent(handle)}` } : null;
}

// Motivo detalhado de um erro (tipo, mensagem, HTTP e causa de rede) para o log do Render.
function describeError(err) {
  if (!err) return 'erro desconhecido';
  const parts = [`${err.name || 'Error'}: ${err.message || String(err)}`];
  const status = (err.response && err.response.status) || err.status;
  if (status) parts.push(`HTTP ${status}`);
  if (err.code) parts.push(`codigo ${err.code}`);
  if (err.cause) parts.push(`causa: ${err.cause.code || err.cause.message || err.cause}`);
  return parts.join(' | ');
}

// Baixa uma pagina publica do YouTube. Devolve o HTML, ou '' (com o motivo no log).
async function fetchYouTubePage(url) {
  try {
    const page = await fetch(url, {
      headers: {
        'User-Agent': BROWSER_UA,
        'Accept-Language': 'pt-BR,pt;q=0.9,en;q=0.8',
        Accept: 'text/html',
        Cookie: 'CONSENT=YES+cb; SOCS=CAI', // evita a tela de consentimento
      },
      signal: AbortSignal.timeout(LIVEPIX_TIMEOUT_MS),
    });
    if (!page.ok) {
      log(`[youtube] ${url} respondeu HTTP ${page.status}`);
      return '';
    }
    return await page.text();
  } catch (err) {
    log(`[youtube] falha ao abrir ${url}: ${describeError(err)}`);
    return '';
  }
}

// Identificadores do proprio canal (confiaveis).
const YT_OWN_ID_PATTERNS = [
  /<link rel="canonical" href="https:\/\/www\.youtube\.com\/channel\/(UC[A-Za-z0-9_-]{22})"/,
  /"externalId":"(UC[A-Za-z0-9_-]{22})"/,
];
// Dono do video quando /live abre a pagina da transmissao.
const YT_VIDEO_OWNER_RE = /"videoDetails":\{[^{}]*?"channelId":"(UC[A-Za-z0-9_-]{22})"/;
// Ultimo recurso: podem apontar para outro canal citado na pagina.
const YT_FALLBACK_ID_PATTERNS = [
  /"channelId":"(UC[A-Za-z0-9_-]{22})"/,
  /"browseId":"(UC[A-Za-z0-9_-]{22})"/,
];

function findChannelId(html, patterns) {
  for (const re of patterns) {
    const m = re.exec(html);
    if (m) return m[1];
  }
  return null;
}

// Devolve { type, id, label } ou null. Para @handle, le o channelId no HTML publico do canal.
async function resolveYouTube(value) {
  const parsed = parseYouTubeInput(value);
  if (!parsed) {
    log(`[youtube] entrada invalida: ${JSON.stringify(String(value || '').slice(0, 100))}`);
    return null;
  }
  const label = String(value).trim().slice(0, 100);
  if (parsed.liveId) return { type: 'liveId', id: parsed.liveId, label };
  if (parsed.channelId) return { type: 'channelId', id: parsed.channelId, label };

  const base = `https://www.youtube.com/${parsed.path}`;
  const main = await fetchYouTubePage(base);
  let id = findChannelId(main, YT_OWN_ID_PATTERNS);
  if (!id) {
    const live = await fetchYouTubePage(`${base}/live`);
    id =
      findChannelId(live, [YT_VIDEO_OWNER_RE, ...YT_OWN_ID_PATTERNS]) ||
      findChannelId(main, YT_FALLBACK_ID_PATTERNS) ||
      findChannelId(live, YT_FALLBACK_ID_PATTERNS);
    if (!id) {
      const consent = /consent\.youtube\.com|google\.com\/sorry/.test(main + live);
      log(
        `[youtube] channelId nao encontrado para ${label} (pagina: ${main.length} bytes, /live: ${live.length} bytes` +
          `${consent ? ', YouTube devolveu tela de consentimento ou bloqueio' : ''})`
      );
    }
  }
  return id ? { type: 'channelId', id, label } : null;
}

// ============ CONECTOR DO YOUTUBE (InnerTube direto) ============
const YT_HEADERS = {
  'User-Agent':
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
  'Accept-Language': 'pt-BR,pt;q=0.9',
  Cookie: 'CONSENT=YES+cb; SOCS=CAI',
};
const YT_CHAT_URL = 'https://www.youtube.com/youtubei/v1/live_chat/get_live_chat';
const YT_CLIENT_VERSION = '2.20241201.00.00';
const YT_POLL_MS = 2500;
const YT_REQUEST_TIMEOUT_MS = 8 * 1000;
const YT_MAX_POLL_FAILURES = 10; // falhas seguidas ate desistir do chat

// Resumo da pagina para diagnosticar consentimento, login ou bloqueio nos logs.
function describeYouTubePage(html, finalUrl) {
  const title = ((/<title>([\s\S]*?)<\/title>/.exec(html) || [])[1] || '(sem titulo)').trim().slice(0, 120);
  let hint = '';
  if (/consent\.youtube\.com/.test(finalUrl)) hint = ' | tela de CONSENTIMENTO';
  else if (/google\.com\/sorry/.test(finalUrl) || /unusual traffic|g-recaptcha/i.test(html)) hint = ' | BLOQUEIO/captcha';
  else if (/accounts\.google\.com/.test(finalUrl) || /"status":"LOGIN_REQUIRED"/.test(html)) hint = ' | YouTube exige LOGIN (anti-robo)';
  return `titulo="${title}" | ${html.length} bytes | url=${finalUrl.slice(0, 120)}${hint}`;
}

async function getYouTubeHtml(url, signal) {
  const res = await fetch(url, {
    headers: { ...YT_HEADERS, Accept: 'text/html' },
    signal: AbortSignal.any([signal, AbortSignal.timeout(YT_REQUEST_TIMEOUT_MS)]),
  });
  const html = await res.text();
  const finalUrl = res.url || url;
  if (!res.ok) {
    log(`[youtube] HTTP ${res.status} em ${url}: ${describeYouTubePage(html, finalUrl)}`);
    throw new Error(`YouTube respondeu HTTP ${res.status}`);
  }
  return { html, finalUrl };
}

// videoId da live ativa do canal.
async function findLiveVideoId(channelId, signal) {
  const { html, finalUrl } = await getYouTubeHtml(`https://www.youtube.com/channel/${channelId}/live`, signal);
  const canonical = /<link rel="canonical" href="https:\/\/www\.youtube\.com\/watch\?v=([A-Za-z0-9_-]{11})"/.exec(html);
  if (canonical) return canonical[1];
  // Sem canonical, um "videoId" qualquer pode ser um video antigo: so vale se a pagina indicar live agora.
  const loose = /"isLiveNow":true/.test(html) && /"videoId":"([A-Za-z0-9_-]{11})"/.exec(html);
  if (loose) return loose[1];
  log(`[youtube] sem live ativa em /channel/${channelId}/live: ${describeYouTubePage(html, finalUrl)}`);
  throw new Error('Live não encontrada no canal');
}

// API key e primeiro token do chat, lidos da pagina do video.
async function readLiveChatPage(liveId, signal) {
  const { html, finalUrl } = await getYouTubeHtml(`https://www.youtube.com/watch?v=${liveId}`, signal);
  const apiKey = (/"INNERTUBE_API_KEY":"([^"]+)"/.exec(html) || [])[1];
  // So o token do chat: a pagina tem outros "continuation" (comentarios, recomendados).
  const continuation = (/"liveChatRenderer":\{[\s\S]*?"continuation":"([^"]+)"/.exec(html) ||
    /"reloadContinuationData":\{"continuation":"([^"]+)"/.exec(html.slice(Math.max(html.indexOf('"liveChatRenderer"'), 0))) ||
    [])[1];
  if (!apiKey || !continuation || /"isReplay":true/.test(html)) {
    const reason = /"isReplay":true/.test(html)
      ? 'a live ja terminou'
      : !apiKey ? 'INNERTUBE_API_KEY nao encontrada' : 'token do chat nao encontrado (live offline ou chat desativado)';
    log(`[youtube] video ${liveId}: ${reason}: ${describeYouTubePage(html, finalUrl)}`);
    throw new Error(reason);
  }
  return { apiKey, continuation };
}

// Converte uma acao do InnerTube para o formato que onYouTubeChat espera (ou null).
function toChatItem(action) {
  const item = (action && action.addChatItemAction && action.addChatItemAction.item) || {};
  const text = item.liveChatTextMessageRenderer;
  const paid = item.liveChatPaidMessageRenderer;
  const sticker = item.liveChatPaidStickerRenderer;
  const member = item.liveChatMembershipItemRenderer;
  const r = text || paid || sticker || member;
  if (!r) return null;

  const runs = (r.message || r.headerSubtext || {}).runs || [];
  const badges = (r.authorBadges || []).map((b) => b.liveChatAuthorBadgeRenderer || {});
  const chatItem = {
    id: r.id,
    author: {
      name: (r.authorName && r.authorName.simpleText) || '',
      channelId: r.authorExternalChannelId,
    },
    message: runs.map((run) => {
      if (!run.emoji) return { text: run.text || '' };
      const e = run.emoji;
      return { emojiText: e.isCustomEmoji ? (e.shortcuts && e.shortcuts[0]) || '' : e.emojiId || '' };
    }),
    // Selo de membro tem imagem propria (customThumbnail).
    isMembership: Boolean(member) || badges.some((b) => b.customThumbnail),
    isOwner: badges.some((b) => b.icon && b.icon.iconType === 'OWNER'),
    timestamp: new Date(Number(r.timestampUsec) / 1000),
  };
  if (paid || sticker) {
    chatItem.superchat = { amount: (r.purchaseAmountText && r.purchaseAmountText.simpleText) || '' };
  }
  return chatItem;
}

// Mesma interface usada pelo servidor: start(), stop(), eventos 'chat', 'error' e 'end'.
class LiveChat extends EventEmitter {
  constructor(target) {
    super();
    this.target = target; // { liveId } ou { channelId }
    this.abort = new AbortController();
    this.timer = null;
    this.failures = 0;
  }

  get stopped() {
    return this.abort.signal.aborted;
  }

  async start() {
    try {
      const { signal } = this.abort;
      const liveId = this.target.liveId || (await findLiveVideoId(this.target.channelId, signal));
      const { apiKey, continuation } = await readLiveChatPage(liveId, signal);
      if (this.stopped) return false;
      this.apiKey = apiKey;
      this.continuation = continuation;
      this.schedule(0);
      return true;
    } catch (err) {
      if (!this.stopped) this.emit('error', err);
      return false;
    }
  }

  stop() {
    clearTimeout(this.timer);
    this.timer = null;
    this.abort.abort(); // cancela tambem o pedido em andamento
  }

  // O proximo pedido so e agendado depois que o anterior termina (sem sobreposicao).
  schedule(ms) {
    if (!this.stopped) this.timer = setTimeout(() => this.poll(), ms);
  }

  end(reason) {
    if (this.stopped) return;
    this.emit('end', reason);
    this.stop();
  }

  async poll() {
    try {
      const res = await fetch(`${YT_CHAT_URL}?key=${encodeURIComponent(this.apiKey)}`, {
        method: 'POST',
        headers: { ...YT_HEADERS, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          context: { client: { clientName: 'WEB', clientVersion: YT_CLIENT_VERSION } },
          continuation: this.continuation,
        }),
        signal: AbortSignal.any([this.abort.signal, AbortSignal.timeout(YT_REQUEST_TIMEOUT_MS)]),
      });
      if (!res.ok) throw new Error(`get_live_chat respondeu HTTP ${res.status}`);
      const json = await res.json();
      if (this.stopped) return;

      const chat = json && json.continuationContents && json.continuationContents.liveChatContinuation;
      if (!chat) return this.end('live encerrada (resposta sem chat)');
      this.failures = 0;

      for (const action of chat.actions || []) {
        if (this.stopped) return;
        const chatItem = toChatItem(action);
        if (chatItem) this.emit('chat', chatItem);
      }

      const next = (chat.continuations || [])[0] || {};
      const data = next.invalidationContinuationData || next.timedContinuationData || next.reloadContinuationData;
      if (!data || !data.continuation) return this.end('live encerrada (sem continuation)');
      this.continuation = data.continuation;
    } catch (err) {
      if (this.stopped) return;
      this.failures += 1;
      this.emit('error', err);
      if (this.failures >= YT_MAX_POLL_FAILURES) return this.end(`${this.failures} falhas seguidas: ${err.message}`);
    }
    this.schedule(YT_POLL_MS);
  }
}

function youtubeText(chatItem) {
  const parts = Array.isArray(chatItem.message) ? chatItem.message : [];
  return parts
    .map((part) => (part && (part.text || part.emojiText)) || '')
    .join('')
    .normalize('NFKC')
    .replace(/[\u200B-\u200F\u2060\uFEFF]/g, '')
    .trim();
}

// "R$ 1.000,00", "R$10.00", "US$5.00", "¥500" -> { value, isBrl }
function parseSuperChatAmount(amount) {
  const text = String(amount || '').replace(/\s+/g, '');
  const digits = (/\d[\d.,]*/.exec(text) || [''])[0].replace(/[.,]+$/, '');
  const decimals = /[.,](\d{1,2})$/.exec(digits);
  const integer = (decimals ? digits.slice(0, decimals.index) : digits).replace(/[.,]/g, '');
  const value = integer ? Number(`${integer}.${decimals ? decimals[1] : '0'}`) : NaN;
  return { value, isBrl: /^(R\$|BRL)/i.test(text) };
}

function addSupremo(room, nick, points) {
  const key = nick.toLowerCase();
  const entry = room.supremo.get(key) || { nick, count: 0 };
  entry.count += points;
  room.supremo.set(key, entry);
}

// So aceita comando explicito (!Nick, .Nick, /Nick, nick Nick) ou @Nick.
function explicitNick(text) {
  return parseNickCommand(text).nick || (/(?:^|\s)@([A-Za-z0-9_]{3,20})(?![A-Za-z0-9_])/.exec(text) || [])[1] || null;
}

// Nivel do Super Chat pelas metas (em R$) que o Roblox envia no /poll.
function superChatTier(goals, reais) {
  if (reais >= goals.galaxy) return 'VIP_Galaxia';
  if (reais >= goals.high) return 'VIP_Portal';
  if (reais >= goals.mid) return 'VIP_Raio';
  if (reais >= goals.low) return 'VIP';
  return null;
}

function onSuperChat(room, user, viewerId, text, amount) {
  const { value, isBrl } = parseSuperChatAmount(amount);
  if (!Number.isFinite(value) || value <= 0) {
    log(`[sala ${room.code}] Super Chat sem valor legivel: ${JSON.stringify(amount)}`);
    return;
  }
  // Outras moedas nao sao comparaveis com reais (ex.: 500 ienes): valem o nivel minimo (VIP).
  const reais = isBrl ? value : 1;
  const tier = isBrl ? superChatTier(room.goals, reais) : 'VIP';
  const points = Math.max(10, Math.round(reais * 10));
  // Ordem: comando na mensagem, depois nick ja cadastrado. Palavra solta nao vira nick.
  const nick = explicitNick(text) || user.robloxNick;
  log(`[sala ${room.code}] Super Chat ${amount} | nick: ${nick || '(ainda sem nick)'}`);

  if (!nick) {
    // Guarda o credito; sai quando a pessoa mandar !SeuNick.
    if (tier && user.pendingVip.length < MAX_PENDING_VIP) user.pendingVip.push(tier);
    user.ytPendingPoints = (user.ytPendingPoints || 0) + points;
    user.hasVip = true;
    return;
  }
  user.robloxNick = nick;
  room.userNicks.set(viewerId.toLowerCase(), nick);
  addSupremo(room, nick, points);
  if (tier) {
    pushEvent(room, nick, tier);
    user.hasVip = true;
    user.lastEntryAt = Date.now();
  } else {
    log(`[sala ${room.code}] Super Chat abaixo da meta minima (R$ ${room.goals.low}): so conta no ranking`);
  }
}

function onYouTubeChat(room, chatItem) {
  const author = (chatItem && chatItem.author) || {};
  if (!author.channelId) return;
  // Identidade pelo channelId: o nome e livre e poderia imitar o criador.
  const viewerId = `yt:${author.channelId}`;
  const text = youtubeText(chatItem);
  const data = { comment: text, user: { displayId: viewerId, nickname: author.name } };
  console.log(`[chat yt] ${author.name} (${author.channelId}): ${JSON.stringify(text)}`);

  const user = getUser(room, viewerId);
  if (!user) return;
  user.chats = (user.chats || 0) + 1; // Ranking Top Chat (inclui Super Chat)
  user.displayName = String(author.name || '').slice(0, 60); // exibido enquanto nao ha nick

  if (chatItem.superchat) {
    countVote(room, viewerId, text);
    tryRaffleEntry(room, data, text);
    room.stats.chats += 1;
    onSuperChat(room, user, viewerId, text, chatItem.superchat.amount);
    return; // nao passa por onChat para nao gerar tambem uma entrada Comum
  }

  // isMembership marca qualquer mensagem de membro (selo), entao o VIP sai uma vez por live.
  // Exige comando explicito: o texto automatico de boas-vindas nao pode virar nick.
  const nick = chatItem.isMembership === true && !user.ytMemberVip ? parseNickCommand(text).nick : null;
  if (nick) {
    user.ytMemberVip = true;
    user.pendingVip.push('VIP'); // ESTRELA; onChat entrega junto com o nick
    user.hasVip = true;
    // Ja na fila com o mesmo nick: onChat ignoraria, entao entrega aqui.
    if (user.robloxNick && user.robloxNick.toLowerCase() === nick.toLowerCase()) settleUser(room, user);
  }

  if (chatItem.isOwner) user.lastCommonAt = 0; // dono do canal sem cooldown
  onChat(room, data); // tambem conta o voto (countVote)

  // Credito pendente de quem ja esta na fila e pontos guardados de Super Chat sem nick.
  if (user.robloxNick) {
    if (user.pendingVip.length > 0) settleUser(room, user);
    if (user.ytPendingPoints) {
      addSupremo(room, user.robloxNick, user.ytPendingPoints);
      user.ytPendingPoints = 0;
    }
  }
}

// Devolve { ok: true } ou { ok: false, error }. Nunca lanca excecao.
async function connectYouTube(room, extra = false) {
  const connKey = extra ? 'ytConn' : 'conn';
  const genKey = extra ? 'ytGen' : 'connGen';
  const busyKey = extra ? 'ytConnecting' : 'connecting';
  const target = room.yt;
  if (!target) return { ok: false, error: 'sem canal do YouTube' };
  room[busyKey] = true;
  room[genKey] += 1;
  const gen = room[genKey];
  const current = () => !room.closed && room[genKey] === gen;
  const since = Date.now() - YT_HISTORY_MARGIN_MS;
  let lastError = null;
  let errors = 0;
  let lastErrorAt = 0;
  let timer = null;
  let liveChat = null;
  if (!extra) room.stats = { frames: 0, messages: 0, chats: 0 };

  try {
    liveChat = new LiveChat(target.type === 'liveId' ? { liveId: target.id } : { channelId: target.id });
    liveChat.on('error', (err) => {
      lastError = err;
      if (!current() || room[connKey] !== liveChat) return;
      const now = Date.now();
      errors = now - lastErrorAt < 10 * 1000 ? errors + 1 : 1;
      lastErrorAt = now;
      if (errors === 1) log(`[sala ${room.code}] erro YouTube ${target.label}: ${describeError(err)}`);
      if (errors >= YT_MAX_ERRORS) {
        log(`[sala ${room.code}] live do YouTube ${target.label} encerrada ou indisponivel`);
        if (extra) dropExtraYouTube(room);
        else dropConnection(room);
      }
    });
    // O conector encerra sozinho (fim da live ou falhas seguidas) e avisa por 'end'.
    liveChat.on('end', (reason) => {
      if (!current() || room[connKey] !== liveChat) return;
      log(`[sala ${room.code}] chat do YouTube ${target.label} encerrado: ${reason || 'sem motivo informado'}`);
      if (extra) dropExtraYouTube(room);
      else dropConnection(room);
    });
    liveChat.on('chat', (chatItem) => {
      if (!current()) return;
      try {
        room.stats.frames += 1;
        room.stats.messages += 1;
        // O YouTube pode repetir mensagens e reenvia o historico recente ao conectar.
        if (chatItem.timestamp && chatItem.timestamp.getTime() < since) return;
        if (room.ytSeen.has(chatItem.id)) return;
        room.ytSeen.add(chatItem.id);
        if (room.ytSeen.size > YT_MAX_SEEN) room.ytSeen.delete(room.ytSeen.values().next().value);
        onYouTubeChat(room, chatItem);
      } catch (err) {
        log(`[sala ${room.code}] erro ao processar chat do YouTube:`, err && err.message ? err.message : err);
      }
    });

    const starting = liveChat.start();
    const chat = liveChat;
    // Se o start terminar depois do tempo limite ou de um /disconnect, para o chat.
    let abandoned = false;
    starting.then((ok) => { if (ok && (abandoned || !current())) stopYouTube(chat); }).catch(() => {});
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(() => {
        abandoned = true;
        reject(new Error('tempo esgotado ao conectar'));
      }, CONNECT_TIMEOUT_MS);
    });
    if (!(await Promise.race([starting, timeout]))) throw lastError || new Error('live nao encontrada');
    if (!current()) {
      stopYouTube(liveChat);
      return { ok: false, error: 'conexao substituida' };
    }
    room[connKey] = liveChat;
    room.everConnected = true;
    log(`[sala ${room.code}] conectado na live do YouTube ${target.label}`);
    return { ok: true };
  } catch (err) {
    if (liveChat) stopYouTube(liveChat);
    const message = err && err.message ? err.message : String(err);
    if (current()) log(`[sala ${room.code}] nao conectou no YouTube ${target.label} (${target.type} ${target.id}): ${describeError(err)}`);
    return { ok: false, error: message };
  } finally {
    clearTimeout(timer);
    if (room[genKey] === gen) room[busyKey] = false;
  }
}

function ensureConnection(room) {
  // Sala dupla (dono): o servidor religa sozinho o lado que cair.
  if (room.dual && !room.closed) {
    const now = Date.now();
    if (!room.conn && !room.connecting && now >= room.nextRetryAt) {
      room.nextRetryAt = now + RETRY_MAX_MS;
      connectRoom(room);
    }
    if (!room.ytConn && !room.ytConnecting && now >= room.ytRetryAt) {
      room.ytRetryAt = now + RETRY_MAX_MS;
      connectYouTube(room, true);
    }
    return;
  }
  if (room.closed || room.conn || room.connecting || !room.tiktok) return;
  if (room.mode === 'direct') return; // sala ligada por /connect: so o Roblox reconecta
  if (Date.now() < room.nextRetryAt) return;
  connectRoom(room);
}

function switchTiktok(room, handle) {
  dropExtraYouTube(room);
  // Troca de @: derruba a conexao antiga e zera o estado ligado ao streamer anterior.
  room.connGen += 1;
  safeDisconnect(room.conn);
  room.conn = null;
  room.connecting = false;
  room.users = new Map();
  room.supremo = new Map();
  room.userNicks = new Map();
  room.votes = new Map();
  room.queue = null;
  room.lpClientId = ''; // credenciais sao do streamer anterior
  room.lpClientSecret = '';
  room.lpFromEnv = false;
  room.nextRetryAt = 0;
  room.retryDelay = RETRY_MIN_MS;
  room.everConnected = false;
  room.tiktok = handle;
  room.platform = 'tiktok';
  room.yt = null;
  room.ytSeen = new Set();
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

  // Antes de qualquer alteracao: quem esta em conflito nao renova nem mexe na sala.
  if (roomConflict(rooms.get(code), body)) return fail(res, ROOM_IN_USE_MSG);

  // Sala derrubada por um VIP: avisa o motivo (ela so volta chamando /connect de novo).
  const kickInfo = kicked.get(code);
  if (kickInfo && !rooms.has(code)) {
    kickInfo.lastPoll = Date.now();
    return res.status(200).json({ ok: false, error: kickInfo.reason, reason: kickInfo.reason, kicked: true, ...slotCounts() });
  }

  // Sala do YouTube so existe via /connect: o poll nunca cria uma conexao TikTok no lugar dela.
  if (body.platform === 'youtube' && !rooms.has(code) && !replaced.has(code)) {
    return fail(res, 'sala nao conectada: chame /connect');
  }

  let handle = String(body.tiktok || '').trim().replace(/^@+/, '');
  // Sala ligada por /connect: o @ vem da sala (o campo "tiktok" do poll e opcional).
  const known = rooms.get(code);
  if (known && known.tiktok && (known.mode === 'direct' || !handle)) handle = known.tiktok;
  if (!handle && !replaced.has(code)) return fail(res, 'sala nao conectada: chame /connect');
  const isYouTube = Boolean(known && known.platform === 'youtube' && handle === known.tiktok);
  if (handle && !isYouTube && !TIKTOK_RE.test(handle)) return fail(res, 'tiktok invalido');

  const readGoal = (value, fallback) => {
    const n = Math.floor(Number(value));
    return Number.isFinite(n) && n >= 1 ? Math.min(n, MAX_GOAL) : fallback;
  };
  const low = readGoal(body.goal, DEFAULT_GOAL);
  const mid = Math.max(low, readGoal(body.goalMid, DEFAULT_GOAL_MID));
  const high = Math.max(mid, readGoal(body.goalHigh, DEFAULT_GOAL_HIGH));
  const galaxy = Math.max(high, readGoal(body.goalGalaxy, DEFAULT_GOAL_GALAXY));

  const key = handle.toLowerCase();

  // Uma sala ja substituida que continua consultando nao pode derrubar a nova.
  const old = replaced.get(code);
  if (old && (!handle || old.handle === key || old.handle.startsWith('yt:'))) {
    old.lastPoll = Date.now();
    return fail(res, 'sala substituida por outra mais nova');
  }

  if ((!known || !known.tiktok || known.tiktok.toLowerCase() !== key) && handleTaken(code, key, body)) {
    return fail(res, HANDLE_IN_USE_MSG);
  }

  // Sala nova criada pelo poll tambem passa pela trava de vagas.
  let newSlot = null;
  if (!rooms.has(code)) {
    const gate = admitRoom(code, key, body.isOwner === true, body.isPriorityVip === true);
    if (!gate.ok) return res.status(200).json(gate.body);
    newSlot = gate.slot;
  }

  const existing = rooms.get(code);
  if (!existing || !existing.tiktok || existing.tiktok.toLowerCase() !== key) {
    replaceRooms(code, key);
  }

  const room = getRoom(code, true);
  if (!room) return fail(res, 'limite de salas atingido');

  room.lastPoll = Date.now();
  if (newSlot) room.slot = newSlot;
  if (typeof body.isOwner === 'boolean') room.isOwner = body.isOwner;
  if (typeof body.isPriorityVip === 'boolean') room.isPriorityVip = body.isPriorityVip;

  if (room.tiktok && room.tiktok.toLowerCase() !== handle.toLowerCase()) {
    switchTiktok(room, handle);
  } else if (!room.tiktok) {
    room.tiktok = handle;
  }

  const g = room.goals;
  const goalsChanged = g.low !== low || g.mid !== mid || g.high !== high || g.galaxy !== galaxy;
  if (goalsChanged) room.goals = { low, mid, high, galaxy };

  room.queue = Array.isArray(body.queue)
    ? new Set(body.queue.slice(0, 500).map((n) => String(n).toLowerCase()))
    : null;

  room.allowNoPrefix = body.allowNoPrefix === true;

  room.votingActive = body.votingActive === true;
  if (!room.votingActive) room.votes.clear();

  // Sorteio do Chat: cada abertura (false -> true) comeca uma rodada vazia.
  const raffleActive = body.raffleActive === true;
  if (raffleActive && !room.raffleActive) room.raffleEntries = new Map();
  room.raffleActive = raffleActive;

  ensureConnection(room);

  // Cursor: ultimo seq que o Roblox confirmou ter recebido.
  let cursor = Number(body.cursor);
  if (!Number.isFinite(cursor) || cursor < 0) cursor = 0;

  // Descarta o que o Roblox ja recebeu e devolve os proximos.
  room.events = room.events.filter((ev) => ev.seq > cursor);
  if (goalsChanged) {
    for (const user of room.users.values()) {
      if (user.progress > 0) settleUser(room, user);
    }
  }
  const batch = room.events.slice(0, MAX_EVENTS_PER_RESPONSE);
  const newCursor = batch.length > 0 ? batch[batch.length - 1].seq : cursor;

  const topLikes = buildRanking(room, 'likes', false);
  const topGifts = buildRanking(room, 'gifts', true); // presentes + LivePix
  const topChat = buildRanking(room, 'chats', false);
  const pick = (list) => (list.length ? { nick: list[0].user, count: list[0].points, tiktokUser: list[0].tiktokUser } : null);

  for (const ev of batch) {
    if (ev.type === 'follow') console.log(`[follow] ${ev.user} (sala ${room.code})`);
  }

  return res.status(200).json({
    ok: true,
    ...slotCounts(),
    cursor: String(newCursor),
    events: batch.map((ev) => ({
      id: ev.id,
      // follow preenche nick e user; grant_influencer usa so targetRobloxNick
      nick: ev.type === 'follow' ? ev.user : ev.type === 'grant_influencer' || ev.type === 'creator_cmd' ? undefined : ev.nick,
      cmd: ev.cmd,
      target: ev.target,
      message: ev.message,
      targetRobloxNick: ev.targetRobloxNick,
      fromCreator: ev.fromCreator,
      value: ev.value,
      priority: ev.priority,
      user: ev.user,
      oldNick: ev.oldNick,
      newNick: ev.newNick,
      viewerId: ev.viewerId,
      displayName: ev.displayName,
      robloxNick: ev.robloxNick,
      type: ev.type,
    })),
    topLike: pick(topLikes),
    topLikes,
    topGift: pick(topGifts),
    topGifts,
    topSupremo: topGifts,
    topPresentes: topGifts,
    topChat,
    votes: tallyVotes(room),
    tiktokConnected: Boolean(room.conn || room.ytConn),
    dual: room.dual,
    tiktokUser: room.platform === 'youtube' && room.yt ? room.yt.label : room.tiktok || null,
    platform: room.platform,
  });
}

// ============ API DO LIVEPIX ============
const livepixTokens = new Map(); // clientId -> { value, expiresAt, secretHash }
const livepixTokenRequests = new Map(); // clientId + hash do secret -> pedido em andamento

// Salva as credenciais enviadas no /connect. Envio vazio mantem as que a sala ja tinha.
function setLivepixCredentials(room, body, isOwner) {
  const read = (value) => (typeof value === 'string' ? value.trim().slice(0, 300) : '');
  const id = read(body.livepixClientId);
  const secret = read(body.livepixClientSecret);
  if (!isOwner && room.lpFromEnv) {
    // Sala deixou de ser do dono: nao pode continuar com as credenciais dele.
    room.lpClientId = '';
    room.lpClientSecret = '';
    room.lpFromEnv = false;
  }
  if (id && secret) {
    room.lpClientId = id;
    room.lpClientSecret = secret;
    room.lpFromEnv = false;
  } else if (id || secret) {
    log(`[sala ${room.code}] LivePix incompleto no /connect: envie o client id e o secret`);
  } else if (isOwner && !room.lpClientId && LIVEPIX_CLIENT_ID && LIVEPIX_CLIENT_SECRET) {
    room.lpClientId = LIVEPIX_CLIENT_ID;
    room.lpClientSecret = LIVEPIX_CLIENT_SECRET;
    room.lpFromEnv = true;
  }
}

// Credenciais da sala; sala do dono criada so pelo /poll usa as variaveis de ambiente.
function livepixCredentials(room) {
  if (room.lpClientId && room.lpClientSecret && (room.isOwner || !room.lpFromEnv)) {
    return { clientId: room.lpClientId, clientSecret: room.lpClientSecret };
  }
  if (room.isOwner && LIVEPIX_CLIENT_ID && LIVEPIX_CLIENT_SECRET) {
    return { clientId: LIVEPIX_CLIENT_ID, clientSecret: LIVEPIX_CLIENT_SECRET };
  }
  return null;
}

function hashSecret(secret) {
  return crypto.createHash('sha256').update(secret).digest('hex');
}

async function requestLivepixToken({ clientId, clientSecret }) {
  const res = await fetch(LIVEPIX_TOKEN_URL, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grant_type: 'client_credentials',
      client_id: clientId,
      client_secret: clientSecret,
      scope: LIVEPIX_SCOPE,
    }).toString(),
    signal: AbortSignal.timeout(LIVEPIX_TIMEOUT_MS),
  });
  if (!res.ok) throw new Error(`token recusado (HTTP ${res.status})`);
  const json = await res.json();
  if (!json || !json.access_token) throw new Error('resposta de token sem access_token');
  // Renova 1 minuto antes de expirar.
  const ttl = Number(json.expires_in) || 3600;
  livepixTokens.delete(clientId);
  livepixTokens.set(clientId, {
    value: json.access_token,
    expiresAt: Date.now() + Math.max(ttl - 60, 0) * 1000,
    secretHash: hashSecret(clientSecret),
  });
  if (livepixTokens.size > MAX_LIVEPIX_TOKENS) livepixTokens.delete(livepixTokens.keys().next().value);
  return json.access_token;
}

function getLivepixToken(creds) {
  const secretHash = hashSecret(creds.clientSecret);
  const cached = livepixTokens.get(creds.clientId);
  // Confere o secret: saber o client id de outra pessoa nao pode dar acesso ao token dela.
  if (cached && cached.secretHash === secretHash && Date.now() < cached.expiresAt) return Promise.resolve(cached.value);
  const requestKey = `${creds.clientId}:${secretHash}`;
  let request = livepixTokenRequests.get(requestKey);
  if (!request) {
    request = requestLivepixToken(creds).finally(() => livepixTokenRequests.delete(requestKey));
    livepixTokenRequests.set(requestKey, request);
  }
  return request;
}

// Devolve o campo "data" do recurso, ou null se ele nao existir (404).
async function livepixGet(creds, path, retried) {
  const token = await getLivepixToken(creds);
  const res = await fetch(`${LIVEPIX_API_URL}${path}`, {
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
    signal: AbortSignal.timeout(LIVEPIX_TIMEOUT_MS),
  });
  if (res.status === 401 && !retried) {
    // Token revogado antes da hora: descarta e tenta uma vez com outro.
    if (livepixTokens.get(creds.clientId)?.value === token) livepixTokens.delete(creds.clientId);
    return livepixGet(creds, path, true);
  }
  if (res.status === 404) return null;
  if (!res.ok) throw new Error(`GET ${path} falhou (HTTP ${res.status})`);
  const json = await res.json();
  return (json && json.data) || null;
}

async function fetchLivepixResource(creds, id) {
  const safeId = encodeURIComponent(id);
  return (await livepixGet(creds, `/messages/${safeId}`)) || livepixGet(creds, `/payments/${safeId}`);
}

// ============ WEBHOOK DO LIVEPIX ============
const RESOURCE_ID_RE = /^[A-Za-z0-9_-]{1,100}$/;

// Nick do Live Pix: so com prefixo (!Nome, /Nome, .Nome, @Nome ou !nick Nome).
function extractPixNick(message) {
  const text = String(message || '').slice(0, 500);
  const patterns = [
    /(?:^|\s)[!/.]nick(?:\s*:\s*|\s+)@?([A-Za-z0-9_]{3,20})(?![A-Za-z0-9_])/i,
    /(?:^|[^A-Za-z0-9_])@([A-Za-z0-9_]{3,20})(?![A-Za-z0-9_])/,
    /(?:^|\s)[!/.]([A-Za-z0-9_]{3,20})(?![A-Za-z0-9_])/,
  ];
  for (const re of patterns) {
    const m = re.exec(text);
    if (m && m[1].toLowerCase() !== 'nick' && !/^\d+$/.test(m[1])) return m[1];
  }
  return null;
}

function addPix(room, nick, value) {
  addSupremo(room, nick, Math.max(10, Math.round(value * 10)));
  const tier = PIX_TIERS.find(([min]) => value >= min);
  if (tier) pushEvent(room, nick, tier[1]);
}

// Correcao manual pelo menu do dono:
//   newNick + oldNick          -> troca o nick (fila, pontos e gigante)
//   newNick + oldNick + value  -> troca e garante a entrada (quando o nick errado nem entrou)
//   newNick                    -> entrega o Live Pix pendente mais antigo
//   newNick + value            -> lancamento manual, se nao houver pendente
function handlePixFix(req, res) {
  if (!keyOk(req)) return fail(res, 'chave invalida');
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const room = rooms.get(String(body.roomCode || '').trim().toUpperCase());
  if (!room) return fail(res, 'sala nao conectada');
  // So o servidor Roblox que ligou a sala corrige Pix.
  if (room.jobId && readJobId(body) !== room.jobId) return fail(res, ROOM_IN_USE_MSG);
  const clean = (v) => String(v || '').trim().replace(/^[!/.@]+/, '');
  const newNick = clean(body.newNick);
  const oldNick = clean(body.oldNick);
  const value = Number(body.value) > 0 ? Math.min(Number(body.value), 10000) : 0;
  if (!ROBLOX_NICK_RE.test(newNick)) return fail(res, 'nick certo invalido');

  let message;
  if (oldNick) {
    if (!ROBLOX_NICK_RE.test(oldNick)) return fail(res, 'nick errado invalido');
    if (oldNick.toLowerCase() === newNick.toLowerCase()) return fail(res, 'os dois nicks sao iguais');
    const moved = room.supremo.get(oldNick.toLowerCase());
    room.supremo.delete(oldNick.toLowerCase());
    if (moved) addSupremo(room, newNick, moved.count);
    else if (value) addSupremo(room, newNick, Math.max(10, Math.round(value * 10)));
    pushEvent(room, newNick, 'UpdateNick', { oldNick, newNick });
    const tier = value && PIX_TIERS.find(([min]) => value >= min);
    if (tier) pushEvent(room, newNick, tier[1]);
    message = `Troca enviada: ${oldNick} -> ${newNick}`;
  } else if (room.pendingPix.length) {
    const pix = room.pendingPix.shift();
    addPix(room, newNick, pix.value);
    message = `Pix de R$ ${pix.value.toFixed(2)} entregue para ${newNick}`;
  } else if (value) {
    addPix(room, newNick, value);
    message = `Lancado R$ ${value.toFixed(2)} para ${newNick}`;
  } else {
    return fail(res, 'nao ha Pix pendente: preencha o valor');
  }
  log(`[sala ${room.code}] correcao do dono: ${message}`);
  return res.status(200).json({ ok: true, message, pending: room.pendingPix.length });
}

// O webhook so traz o ID: a mensagem e o valor vem da API, nunca do corpo recebido.
// Responder 4xx/5xx faz o LivePix reenviar, entao falhas temporarias devolvem 503.
async function handleWebhook(req, res) {
  const code = String(req.params.roomCode || '').trim().toUpperCase();
  const token = req.query && typeof req.query.t === 'string' ? req.query.t : '';
  if (!keyOk(req) && !safeEqual(token, webhookToken(code))) {
    return res.status(401).json({ ok: false, error: 'chave invalida' });
  }
  if (!ROOM_RE.test(code)) return res.status(400).json({ ok: false, error: 'roomCode invalido' });

  const payload = req.body && typeof req.body === 'object' ? req.body : {};
  const id = String((payload.resource && payload.resource.id) || '');
  if (!RESOURCE_ID_RE.test(id)) {
    log(`[sala ${code}] webhook sem resource.id valido (campos: ${Object.keys(payload).join(',') || 'nenhum'})`);
    return res.status(200).json({ ok: true, ignored: true });
  }

  // Sem a sala (ou sem credenciais nela) nao da para consultar; o LivePix reenvia depois.
  let room = rooms.get(code);
  const creds = room && livepixCredentials(room);
  if (!creds) {
    log(`[sala ${code}] webhook recusado: sala sem credenciais do LivePix (chame /connect)`);
    return res.status(503).json({ ok: false, error: 'LivePix nao configurado' });
  }

  if (room.seenWebhook.has(id)) return res.status(200).json({ ok: true, duplicate: true });
  if (room.pendingWebhook.has(id)) return res.status(503).json({ ok: false, error: 'em processamento' });

  const pending = room.pendingWebhook;
  pending.add(id);
  let data;
  try {
    data = await fetchLivepixResource(creds, id);
  } catch (err) {
    log(`[sala ${code}] erro na API do LivePix: ${err && err.message ? err.message : err}`);
    return res.status(503).json({ ok: false, error: 'falha ao consultar o LivePix' });
  } finally {
    pending.delete(id);
  }
  if (!data) {
    log(`[sala ${code}] LivePix ainda nao tem o recurso ${id}`);
    return res.status(503).json({ ok: false, error: 'recurso nao encontrado' });
  }

  // Pagamento sem mensagem nao marca o ID: o aviso da mensagem ainda pode chegar.
  const nick = extractPixNick(data.message);
  // Sem nick e sem campo de mensagem (so o pagamento): o aviso da mensagem ainda pode chegar.
  if (!nick && typeof data.message !== 'string') return res.status(200).json({ ok: true, ignored: true });
  const value = Number(data.amount) / 100; // a API informa centavos
  if (!Number.isFinite(value) || value <= 0) {
    log(`[sala ${code}] LivePix ${id} sem valor valido`);
    return res.status(200).json({ ok: true, ignored: true });
  }

  // A sala pode ter sido encerrada durante a consulta.
  room = rooms.get(code);
  if (!room) return res.status(503).json({ ok: false, error: 'sala encerrada' });

  room.seenWebhook.add(id);
  if (room.seenWebhook.size > 200) {
    room.seenWebhook.delete(room.seenWebhook.values().next().value);
  }

  log(`[sala ${code}] LivePix R$ ${value.toFixed(2)} | nick: ${nick || '(PENDENTE)'} | mensagem: ${JSON.stringify(data.message)}`);
  if (nick) addPix(room, nick, value);
  else {
    room.pendingPix.push({ id, value });
    if (room.pendingPix.length > 20) room.pendingPix.shift();
  }
  return res.status(200).json({ ok: true });
}

// ============ CONEXAO DIRETA POR @USUARIO ============
function cleanTiktokUser(value) {
  return String(value || '').replace(/\s+/g, '').replace(/^@+/, '');
}

async function handleConnect(req, res) {
  try {
    if (!keyOk(req)) return fail(res, 'chave invalida');

    const body = req.body && typeof req.body === 'object' ? req.body : {};
    const code = String(body.roomCode || '').trim().toUpperCase();
    if (!ROOM_RE.test(code)) return fail(res, 'roomCode invalido');

    const platform = String(body.platform || 'tiktok').trim().toLowerCase();
    if (platform !== 'tiktok' && platform !== 'youtube') return fail(res, 'platform invalida');

    let yt = null;
    let cleanUser;
    if (platform === 'youtube') {
      // Resolve antes da trava de vagas: um canal invalido nao derruba a sala de ninguem.
      yt = await resolveYouTube(body.youtubeInput || body.tiktokUser);
      if (!yt) return fail(res, OFFLINE_MSG);
      cleanUser = `yt:${yt.id}`;
    } else {
      cleanUser = cleanTiktokUser(body.tiktokUser);
      if (!TIKTOK_RE.test(cleanUser)) return fail(res, 'tiktokUser invalido');
    }
    const key = cleanUser.toLowerCase();

    if (SIGN_API_KEY) SignConfig.apiKey = SIGN_API_KEY;

    // Trava de vagas: 1 dono (sempre entra) + 5 gratuitas + 5 Passe Criador.
    const isOwner = body.isOwner === true;
    const isPriorityVip = body.isPriorityVip === true;
    // Conferido depois do await acima e antes de qualquer alteracao em salas.
    if (roomConflict(rooms.get(code), body)) return fail(res, ROOM_IN_USE_MSG);
    if (handleTaken(code, key, body)) return fail(res, HANDLE_IN_USE_MSG);
    const gate = admitRoom(code, key, isOwner, isPriorityVip);
    if (!gate.ok) return res.status(200).json(gate.body);

    // Quem nao e o dono so pode ter uma live: a sala anterior da mesma conta Roblox e encerrada.
    const userId = readUserId(body);
    if (userId && !isOwner) {
      for (const other of Array.from(rooms.values())) {
        if (other.code === code || other.userId !== userId || !other.tiktok) continue;
        replaced.set(other.code, { handle: other.tiktok.toLowerCase(), lastPoll: Date.now() });
        closeRoom(other, `mesma conta Roblox abriu a sala ${code}`);
      }
    }

    // TikTok + YouTube juntos: exclusivo do dono.
    const extraYt = isOwner && platform === 'tiktok' && body.alsoYoutube ? await resolveYouTube(body.alsoYoutube).catch((err) => {
      log(`[sala ${code}] nao resolveu o YouTube extra: ${describeError(err)}`);
      return null;
    }) : null;

    // Confere de novo: outro servidor pode ter assumido o codigo durante o await acima.
    if (roomConflict(rooms.get(code), body)) return fail(res, ROOM_IN_USE_MSG);

    if (handleTaken(code, key, body)) return fail(res, HANDLE_IN_USE_MSG);

    // Outra sala no mesmo @ e encerrada (evita conexao duplicada).
    replaceRooms(code, key);
    const room = getRoom(code, true);
    if (!room) return fail(res, 'limite de salas atingido');

    room.isOwner = isOwner;
    room.isPriorityVip = isPriorityVip;
    room.slot = gate.slot;
    room.lastPoll = Date.now();
    room.mode = 'direct';
    if (room.tiktok && room.tiktok.toLowerCase() !== key) {
      switchTiktok(room, cleanUser); // outro streamer: derruba a conexao e zera o estado
    } else {
      room.tiktok = cleanUser; // mesmo streamer: so troca a conexao, mantem o ranking
      dropConnection(room);
    }
    room.platform = platform;
    room.yt = yt || extraYt;
    room.userId = userId;
    room.jobId = readJobId(body);
    room.dual = Boolean(extraYt);
    setLivepixCredentials(room, body, isOwner);
    room.nextRetryAt = 0;

    let result = await connectRoom(room);
    if (room.dual) {
      const second = await connectYouTube(room, true);
      room.nextRetryAt = room.ytRetryAt = Date.now() + RETRY_MAX_MS;
      if (second.ok) result = second; // basta um lado entrar; o outro e religado depois
    }
    if (!result.ok) return res.status(200).json({ ok: false, error: OFFLINE_MSG, ...slotCounts() });
    if (yt) {
      return res.status(200).json({
        ok: true,
        ...slotCounts(),
        platform,
        connected: true,
        username: yt.label,
        nickname: yt.label,
        isLive: true,
        tiktokUser: yt.label,
        tiktokConnected: true,
      webhookToken: webhookToken(code),
      });
    }
    const state = room.conn && room.conn.state;
    return res.status(200).json({
      ok: true,
      ...slotCounts(),
      connected: true,
      username: cleanUser,
      nickname: state?.roomInfo?.owner?.nickname || cleanUser,
      isLive: true,
      tiktokUser: cleanUser,
      tiktokConnected: true,
      webhookToken: webhookToken(code),
    });
  } catch (err) {
    log('erro em /connect:', err && err.message ? err.message : err);
    return res.status(200).json({ ok: false, error: OFFLINE_MSG });
  }
}

function handleDisconnect(req, res) {
  try {
    if (!keyOk(req)) return fail(res, 'chave invalida');

    const body = req.body && typeof req.body === 'object' ? req.body : {};
    const code = String(body.roomCode || '').trim().toUpperCase();
    if (!ROOM_RE.test(code)) return fail(res, 'roomCode invalido');

    const room = rooms.get(code);
    if (roomConflict(room, body)) return fail(res, ROOM_IN_USE_MSG);
    if (room) {
      room.mode = 'direct'; // o poll nao reconecta depois de um /disconnect
      dropConnection(room);
      log(`[sala ${code}] desconectada por POST /disconnect`);
    }
    return res.status(200).json({ ok: true, tiktokConnected: false });
  } catch (err) {
    log('erro em /disconnect:', err && err.message ? err.message : err);
    return fail(res, 'erro ao desconectar');
  }
}

// ============ CHECAGEM RAPIDA DE PERFIL ============
// GET /check?user=nome -> confere se o perfil existe e se esta ao vivo (sem criar sala).
// Le so o HTML publico do perfil (nao usa o conector do TikTok).
const BROWSER_UA =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36';

function parseProfileHtml(html) {
  let nickname = '';
  let roomId = '';
  let found = false;
  const m = /<script[^>]*id="__UNIVERSAL_DATA_FOR_REHYDRATION__"[^>]*>([\s\S]*?)<\/script>/.exec(html);
  if (m) {
    try {
      const scope = JSON.parse(m[1])?.['__DEFAULT_SCOPE__'] || {};
      const user = scope['webapp.user-detail']?.userInfo?.user;
      if (user) {
        found = true;
        nickname = String(user.nickname || '');
        roomId = String(user.roomId || '');
      }
    } catch (err) {
      // HTML fora do formato esperado: cai nos padroes abaixo
    }
  }
  if (!found) {
    const n = /"nickname":"([^"]*)"/.exec(html);
    const r = /"roomId":"(\d+)"/.exec(html);
    if (n || r) {
      found = true;
      nickname = n ? n[1] : '';
      roomId = r ? r[1] : '';
    }
  }
  return { found, nickname, isLive: /^\d+$/.test(roomId) && Number(roomId) > 0 };
}

// Nome do canal e se esta ao vivo. Devolve null se nao encontrar.
async function checkYouTubeProfile(raw) {
  const target = await resolveYouTube(raw);
  if (!target) return null;
  const get = async (url) => {
    const r = await fetch(url, {
      headers: { 'User-Agent': BROWSER_UA, 'Accept-Language': 'pt-BR,pt;q=0.9', Cookie: 'SOCS=CAI' },
      signal: AbortSignal.timeout(CHECK_TIMEOUT_MS),
    });
    return r.ok ? r.text() : '';
  };
  const decode = (t) =>
    t.replace(/&#39;/g, "'").replace(/&quot;/g, '"').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
  const isLiveHtml = (html) => /"isLiveNow":true/.test(html);

  if (target.type === 'liveId') {
    const video = `https://www.youtube.com/watch?v=${target.id}`;
    const info = await get(`https://www.youtube.com/oembed?format=json&url=${encodeURIComponent(video)}`);
    if (!info) return null;
    return { nickname: String(JSON.parse(info).author_name || ''), isLive: isLiveHtml(await get(video)) };
  }
  const base = `https://www.youtube.com/channel/${target.id}`;
  const [channel, live] = await Promise.all([get(base), get(`${base}/live`).catch(() => '')]);
  const title = /<meta property="og:title" content="([^"]*)"/.exec(channel);
  return title ? { nickname: decode(title[1]), isLive: isLiveHtml(live) } : null;
}

async function handleCheck(req, res) {
  try {
    if (!keyOk(req)) return fail(res, 'chave invalida');

    const raw = req.query && typeof req.query.user === 'string' ? req.query.user : '';
    if (req.query.platform === 'youtube') {
      const profile = await checkYouTubeProfile(raw);
      if (!profile || !profile.nickname) return res.status(200).json({ ok: false, error: NOT_FOUND_MSG, platform: 'youtube' });
      return res.status(200).json({ ok: true, platform: 'youtube', username: raw.slice(0, 40), ...profile });
    }
    const cleanUser = cleanTiktokUser(raw);
    if (!TIKTOK_RE.test(cleanUser)) return fail(res, NOT_FOUND_MSG);

    const page = await fetch(`https://www.tiktok.com/@${encodeURIComponent(cleanUser)}`, {
      headers: { 'User-Agent': BROWSER_UA, 'Accept-Language': 'pt-BR,pt;q=0.9,en;q=0.8', Accept: 'text/html' },
      signal: AbortSignal.timeout(CHECK_TIMEOUT_MS),
    });
    if (!page.ok) return fail(res, NOT_FOUND_MSG);

    const { found, nickname, isLive } = parseProfileHtml(await page.text());
    if (!found) return fail(res, NOT_FOUND_MSG);

    return res.status(200).json({ ok: true, username: cleanUser, nickname: nickname || cleanUser, isLive: Boolean(isLive) });
  } catch (err) {
    log('erro em /check:', err && err.message ? err.message : err);
    return fail(res, NOT_FOUND_MSG);
  }
}

// ============ SIMULADOR DE CHAT (menu ADM do jogo) ============
// Usa as MESMAS funcoes da live (onChat, onGift, onLike, onSocial) numa sala separada,
// que nao ocupa vaga, nao conecta no TikTok e nao mexe nos rankings da live real.
const sims = new Map(); // roomCode -> sala de teste
const MAX_SIMS = 20;

function handleSimulate(req, res) {
  if (!keyOk(req)) return fail(res, 'chave invalida');
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const code = String(body.roomCode || '').trim().toUpperCase();
  if (!ROOM_RE.test(code)) return fail(res, 'roomCode invalido');

  let room = sims.get(code);
  if (!room || body.reset === true) {
    if (room) clearFollow(room);
    if (!room && sims.size >= MAX_SIMS) {
      const oldest = sims.keys().next().value;
      clearFollow(sims.get(oldest));
      sims.delete(oldest);
    }
    room = createRoom(code);
    room.tiktok = 'simulador';
    sims.set(code, room);
  }
  if (body.reset === true) return res.status(200).json({ ok: true, events: [] });

  const goal = (v, d) => {
    const n = Math.floor(Number(v));
    return Number.isFinite(n) && n >= 1 ? Math.min(n, MAX_GOAL) : d;
  };
  const low = goal(body.goal, DEFAULT_GOAL);
  const mid = Math.max(low, goal(body.goalMid, DEFAULT_GOAL_MID));
  const high = Math.max(mid, goal(body.goalHigh, DEFAULT_GOAL_HIGH));
  room.goals = { low, mid, high, galaxy: Math.max(high, goal(body.goalGalaxy, DEFAULT_GOAL_GALAXY)) };
  room.queue = Array.isArray(body.queue) ? new Set(body.queue.slice(0, 500).map((n) => String(n).toLowerCase())) : null;
  room.allowNoPrefix = body.allowNoPrefix === true;
  room.votingActive = body.votingActive === true;
  if (!room.votingActive) room.votes.clear();
  const raffle = body.raffleActive === true;
  if (raffle && !room.raffleActive) room.raffleEntries = new Map();
  room.raffleActive = raffle;

  const id = String(body.user || '').trim().replace(/^@+/, '').slice(0, 40);
  if (!id) return fail(res, 'informe o @ de quem envia');
  const user = { displayId: id, uniqueId: id, nickname: id };
  const amount = Math.min(Math.max(Math.floor(Number(body.amount)) || 1, 1), MAX_GOAL);

  if (body.kind === 'gift') onGift(room, { user, giftDetails: { giftName: 'Simulado' }, diamondCount: amount, repeatCount: 1 });
  else if (body.kind === 'like') onLike(room, { user, likeCount: amount });
  else if (body.kind === 'follow') onSocial(room, { user, displayType: 'follow' });
  else onChat(room, { user, comment: String(body.message || '').slice(0, 300) });

  const events = room.events.splice(0, MAX_EVENTS_PER_RESPONSE).map((ev) => ({
    ...ev,
    id: `sim_${ev.seq}`,
    nick: ev.type === 'follow' ? ev.user : ev.type === 'grant_influencer' || ev.type === 'creator_cmd' ? undefined : ev.nick,
  }));
  const viewer = room.users.get(id.toLowerCase());
  return res.status(200).json({
    ok: true,
    events,
    votes: tallyVotes(room),
    viewer: viewer ? { nick: viewer.robloxNick, diamonds: viewer.gifts, likes: viewer.likes } : null,
  });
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
app.post('/connect', handleConnect);
app.post('/disconnect', handleDisconnect);
app.get('/check', handleCheck);
app.post('/simulate', handleSimulate);
app.post('/pixfix', handlePixFix);

app.get('/webhook/:roomCode', (req, res) => {
  res.status(200).json({ ok: true });
});
app.post('/webhook/:roomCode', handleWebhook);

// JSON quebrado ou corpo grande demais
app.use((err, req, res, next) => {
  if (res.headersSent) return next(err);
  if (['/', '/poll', '/connect', '/disconnect', '/simulate'].includes(req.path)) return fail(res, 'JSON invalido');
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
  for (const [code, info] of kicked) {
    if (now - info.lastPoll > IDLE_MS) kicked.delete(code);
  }
}, SWEEP_MS);
sweeper.unref();

// A cada 60s, libera a conexao TikTok de salas sem poll ha mais de 2 min (Render Free 512MB).
const connSweeper = setInterval(() => {
  const now = Date.now();
  for (const room of Array.from(rooms.values())) {
    if ((room.conn || room.connecting || room.ytConn) && now - room.lastPoll > CONN_IDLE_MS) {
      dropConnection(room);
      log(`[sala ${room.code}] conexao TikTok liberada (sem polling ha mais de 2 minutos)`);
    }
  }
}, CONN_SWEEP_MS);
connSweeper.unref();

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
  log(
    LIVEPIX_CLIENT_ID && LIVEPIX_CLIENT_SECRET
      ? 'Credenciais do LivePix carregadas'
      : 'AVISO: LivePix do dono nao definido (cada sala usa as credenciais enviadas no /connect)'
  );
});

function shutdown() {
  log('encerrando...');
  clearInterval(sweeper);
  clearInterval(reporter);
  clearInterval(connSweeper);
  for (const room of Array.from(rooms.values())) closeRoom(room, 'servidor desligando');
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
