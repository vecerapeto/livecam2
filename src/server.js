import 'dotenv/config';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import cookieParser from 'cookie-parser';
import cors from 'cors';
import express from 'express';
import { AccessToken } from 'livekit-server-sdk';
import { Server as SocketIOServer } from 'socket.io';
import Stripe from 'stripe';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.join(__dirname, '..');
const publicDir = path.join(rootDir, 'public');
const dataDir = process.env.DATA_DIR || path.join(rootDir, 'data');
const usersFile = path.join(dataDir, 'users.json');
const transactionsFile = path.join(dataDir, 'transactions.json');

const minJoinMs = 2 * 60 * 1000;
const minCountdownMinutes = 1;
const maxCountdownMinutes = 60;

const config = {
  port: Number(process.env.PORT || 3000),
  appBaseUrl: process.env.APP_BASE_URL || 'http://localhost:3000',
  sessionSecret: process.env.SESSION_SECRET || 'dev-secret-change-me',
  adminToken: process.env.ADMIN_TOKEN || '',
  livekitUrl: process.env.LIVEKIT_URL || '',
  livekitApiKey: process.env.LIVEKIT_API_KEY || '',
  livekitApiSecret: process.env.LIVEKIT_API_SECRET || '',
  livekitRoomPrefix: process.env.LIVEKIT_ROOM || 'paid-private-stream',
  stripeSecretKey: process.env.STRIPE_SECRET_KEY || '',
  stripeWebhookSecret: process.env.STRIPE_WEBHOOK_SECRET || '',
  priceCurrency: process.env.PRICE_CURRENCY || 'eur'
};

const stripe = config.stripeSecretKey ? new Stripe(config.stripeSecretKey) : null;
const app = express();
const server = http.createServer(app);
const io = new SocketIOServer(server, {
  cors: {
    origin: config.appBaseUrl,
    credentials: true
  }
});

const sessions = new Map();
const roomStates = new Map();
const broadcasterPresence = new Set();
const viewerConnections = new Map();
const processedStripeSessions = new Set();

const defaultPricingOptions = [
  { minutes: 3, priceCents: 300 },
  { minutes: 4, priceCents: 400 },
  { minutes: 5, priceCents: 500 },
  { minutes: 6, priceCents: 600 },
  { minutes: 7, priceCents: 700 }
];

function ensureDataFile() {
  fs.mkdirSync(dataDir, { recursive: true });
  if (!fs.existsSync(usersFile)) {
    fs.writeFileSync(usersFile, '[]\n', 'utf8');
  }
  if (!fs.existsSync(transactionsFile)) {
    fs.writeFileSync(transactionsFile, '[]\n', 'utf8');
  }
}

function readUsers() {
  ensureDataFile();
  return JSON.parse(fs.readFileSync(usersFile, 'utf8'));
}

function writeUsers(users) {
  ensureDataFile();
  fs.writeFileSync(usersFile, `${JSON.stringify(users, null, 2)}\n`, 'utf8');
}

function readTransactions() {
  ensureDataFile();
  return JSON.parse(fs.readFileSync(transactionsFile, 'utf8'));
}

function appendTransaction(transaction) {
  const transactions = readTransactions();
  transactions.push({
    id: crypto.randomUUID(),
    createdAt: new Date().toISOString(),
    ...transaction
  });
  fs.writeFileSync(transactionsFile, `${JSON.stringify(transactions, null, 2)}\n`, 'utf8');
}

function normalizeEmail(email) {
  return String(email || '').trim().toLowerCase();
}

function canBroadcast(user) {
  return user?.role === 'broadcaster';
}

function isCreditBypassAdmin(user) {
  return normalizeEmail(user?.email) === 'vecerapeto@gmail.com'
    || (Boolean(user?.isAdmin) && Boolean(user?.canAccessPaidRoomsWithoutCredit));
}

function roomNameFor(broadcasterId) {
  return `${config.livekitRoomPrefix}-${broadcasterId}`;
}

function getRoomState(broadcasterId) {
  if (!roomStates.has(broadcasterId)) {
    roomStates.set(broadcasterId, {
      broadcasterId,
      mode: 'free',
      externalStream: null,
      externalSchedule: null,
      countdownMinutes: 5,
      pricingOptions: defaultPricingOptions,
      purchaseCount: 0,
      paidStartedAt: null,
      paidEndsAt: null,
      updatedAt: new Date().toISOString()
    });
  }
  return roomStates.get(broadcasterId);
}

function remainingMsFor(room) {
  if (room.mode !== 'paid' || !room.paidEndsAt) return 0;
  return Math.max(0, new Date(room.paidEndsAt).getTime() - Date.now());
}


function normalizeScheduleMinutes(value, fallback) {
  const minutes = Math.round(Number(value || fallback));
  return Math.max(1, Math.min(maxCountdownMinutes, Number.isFinite(minutes) ? minutes : fallback));
}

function startExternalFreePhase(room, now = Date.now()) {
  if (!room.externalSchedule) return;
  room.mode = 'free';
  room.paidStartedAt = null;
  room.paidEndsAt = null;
  room.purchaseCount = 0;
  room.externalSchedule.phase = 'free';
  room.externalSchedule.phaseStartedAt = new Date(now).toISOString();
  room.externalSchedule.phaseEndsAt = new Date(now + room.externalSchedule.freeMinutes * 60 * 1000).toISOString();
  room.updatedAt = room.externalSchedule.phaseStartedAt;
}

function startExternalPaidPhase(room, now = Date.now()) {
  if (!room.externalSchedule) return;
  room.mode = 'paid';
  room.purchaseCount = 0;
  room.countdownMinutes = room.externalSchedule.paidMinutes;
  room.paidStartedAt = new Date(now).toISOString();
  room.paidEndsAt = new Date(now + room.externalSchedule.paidMinutes * 60 * 1000).toISOString();
  room.externalSchedule.phase = 'paid';
  room.externalSchedule.phaseStartedAt = room.paidStartedAt;
  room.externalSchedule.phaseEndsAt = room.paidEndsAt;
  room.updatedAt = room.paidStartedAt;
}

function advanceExternalSchedules() {
  const now = Date.now();
  let changed = false;
  for (const room of roomStates.values()) {
    if (!room.externalStream?.embedUrl || !room.externalSchedule?.phaseEndsAt) continue;
    if (new Date(room.externalSchedule.phaseEndsAt).getTime() > now) continue;

    if (room.externalSchedule.phase === 'free') {
      startExternalPaidPhase(room, now);
    } else if (room.externalSchedule.repeat) {
      startExternalFreePhase(room, now);
    } else {
      room.externalSchedule.phaseEndsAt = null;
      room.updatedAt = new Date(now).toISOString();
    }

    io.to(roomNameFor(room.broadcasterId)).emit('room:state', serializeRoom(room));
    changed = true;
  }
  if (changed) emitBroadcasters();
}
function normalizePricingOptions(value) {
  const options = Array.isArray(value) ? value : defaultPricingOptions;
  const normalized = options
    .map((item) => ({
      minutes: Math.max(minCountdownMinutes, Math.min(maxCountdownMinutes, Math.round(Number(item?.minutes || 0)))),
      priceCents: Math.max(100, Math.min(50000, Math.round(Number(item?.priceCents ?? Number(item?.priceEuros || 0) * 100))))
    }))
    .filter((item) => Number.isFinite(item.minutes) && Number.isFinite(item.priceCents))
    .sort((a, b) => a.minutes - b.minutes);

  const unique = [];
  for (const item of normalized) {
    const existing = unique.find((entry) => entry.minutes === item.minutes);
    if (existing) {
      existing.priceCents = item.priceCents;
    } else if (unique.length < 5) {
      unique.push(item);
    }
  }
  return unique.length ? unique : defaultPricingOptions;
}

function normalizeExternalStreamUrl(value) {
  const rawUrl = String(value || '').trim();
  if (!rawUrl) return null;

  let parsed;
  try {
    parsed = new URL(rawUrl);
  } catch {
    const error = new Error('Zadaj platny odkaz na YouTube alebo Bunny Stream.');
    error.statusCode = 400;
    throw error;
  }

  if (!['http:', 'https:'].includes(parsed.protocol)) {
    const error = new Error('Odkaz musi zacinat na http alebo https.');
    error.statusCode = 400;
    throw error;
  }

  const hostname = parsed.hostname.toLowerCase().replace(/^www\./, '');
  let type = 'external';
  let embedUrl = parsed.href;
  let cleanPlayer = false;

  if (hostname === 'youtu.be') {
    const videoId = parsed.pathname.split('/').filter(Boolean)[0];
    if (videoId) {
      type = 'youtube';
      embedUrl = `https://www.youtube.com/embed/${encodeURIComponent(videoId)}?autoplay=1&playsinline=1`;
    }
  } else if (hostname.endsWith('youtube.com') || hostname.endsWith('youtube-nocookie.com')) {
    const videoId = parsed.searchParams.get('v');
    const livePath = parsed.pathname.match(/\/live\/([^/?#]+)/);
    const embedPath = parsed.pathname.match(/\/embed\/([^/?#]+)/);
    const shortsPath = parsed.pathname.match(/\/shorts\/([^/?#]+)/);
    const resolvedId = videoId || livePath?.[1] || embedPath?.[1] || shortsPath?.[1];
    if (resolvedId) {
      type = 'youtube';
      embedUrl = `https://www.youtube.com/embed/${encodeURIComponent(resolvedId)}?autoplay=1&playsinline=1`;
    }
  } else if (
    hostname.endsWith('mediadelivery.net')
    || hostname.endsWith('b-cdn.net')
    || hostname.includes('bunny')
  ) {
    type = 'bunny';
    cleanPlayer = true;
    parsed.searchParams.set('autoplay', 'true');
    parsed.searchParams.set('muted', 'true');
    parsed.searchParams.set('preload', 'true');
    parsed.searchParams.set('responsive', 'true');
    parsed.searchParams.set('controls', 'false');
    embedUrl = parsed.href;
  }

  return {
    type,
    url: parsed.href,
    embedUrl,
    cleanPlayer,
    updatedAt: new Date().toISOString()
  };
}

function priceCentsFor(room) {
  const remainingMs = remainingMsFor(room);
  if (remainingMs < minJoinMs) return null;
  const remainingMinutes = Math.ceil(remainingMs / 60000);
  const options = normalizePricingOptions(room.pricingOptions);
  const matched = options
    .slice()
    .reverse()
    .find((item) => remainingMinutes >= item.minutes);
  return matched?.priceCents || options[0].priceCents;
}

function serializeRoom(room) {
  const remainingMs = remainingMsFor(room);
  const priceCents = priceCentsFor(room);
  return {
    ...room,
    pricingOptions: normalizePricingOptions(room.pricingOptions),
    remainingMs,
    priceCents,
    canBuyAccess: room.mode === 'paid' && remainingMs >= minJoinMs && Boolean(priceCents)
  };
}

function publicUser(user) {
  if (!user) return null;
  return {
    id: user.id,
    email: user.email,
    nickname: user.nickname,
    name: user.nickname,
    role: user.role,
    isAdmin: isCreditBypassAdmin(user),
    canAccessPaidRoomsWithoutCredit: isCreditBypassAdmin(user),
    previewImage: user.previewImage || null,
    creditBalanceCents: Number(user.creditBalanceCents || 0),
    createdAt: user.createdAt
  };
}

function emitUserUpdate(userId) {
  const user = findUserById(userId);
  if (user) {
    io.to(`user:${user.id}`).emit('user:update', publicUser(user));
  }
}

function publicBroadcaster(user) {
  const room = getRoomState(user.id);
  return {
    id: user.id,
    nickname: user.nickname,
    previewImage: user.previewImage || null,
    online: broadcasterPresence.has(user.id) || Boolean(room.externalStream?.embedUrl),
    viewerCount: viewerConnections.get(user.id)?.size || 0,
    room: serializeRoom(room)
  };
}

function hashPassword(password, salt = crypto.randomBytes(16).toString('hex')) {
  const hash = crypto.pbkdf2Sync(String(password), salt, 210000, 32, 'sha256').toString('hex');
  return `${salt}:${hash}`;
}

function verifyPassword(password, storedHash) {
  const [salt] = String(storedHash || '').split(':');
  if (!salt) return false;
  return crypto.timingSafeEqual(Buffer.from(hashPassword(password, salt)), Buffer.from(storedHash));
}

function sign(value) {
  return crypto.createHmac('sha256', config.sessionSecret).update(value).digest('base64url');
}

function encodeSession(payload) {
  const body = Buffer.from(JSON.stringify(payload)).toString('base64url');
  return `${body}.${sign(body)}`;
}

function decodeSession(token) {
  if (!token || !token.includes('.')) return null;
  const [body, signature] = token.split('.');
  if (signature !== sign(body)) return null;

  try {
    return JSON.parse(Buffer.from(body, 'base64url').toString('utf8'));
  } catch {
    return null;
  }
}

function setSessionCookie(res, user) {
  const token = encodeSession({ userId: user.id });
  sessions.set(user.id, true);
  res.cookie('livecam_session', token, {
    httpOnly: true,
    sameSite: 'lax',
    secure: config.appBaseUrl.startsWith('https://'),
    maxAge: 1000 * 60 * 60 * 8
  });
}

function findUserById(id) {
  return readUsers().find((user) => user.id === id) || null;
}

function findBroadcasterById(id) {
  const user = findUserById(id);
  return canBroadcast(user) ? user : null;
}

function authFromRequest(req) {
  const token = req.cookies?.livecam_session || req.headers.authorization?.replace(/^Bearer\s+/i, '');
  const session = decodeSession(token);
  if (!session?.userId || !sessions.has(session.userId)) return null;
  return findUserById(session.userId);
}

function requireAuth(req, res, next) {
  const user = authFromRequest(req);
  if (!user) return res.status(401).json({ error: 'Najprv sa prihlas.' });
  req.user = user;
  next();
}

function requireAdminToken(req, res, next) {
  const token = req.headers['x-admin-token'];
  if (!config.adminToken) {
    return res.status(503).json({ error: 'ADMIN_TOKEN nie je nastaveny v .env.' });
  }
  if (token !== config.adminToken) {
    return res.status(401).json({ error: 'Spravcovsky token nesedi.' });
  }
  next();
}

function hasPaidAccess(user, broadcasterId) {
  if (!user) return false;
  if (canBroadcast(user) && user.id === broadcasterId) return true;
  if (isCreditBypassAdmin(user)) return true;
  const room = getRoomState(broadcasterId);
  return Boolean(
    room.paidStartedAt &&
    remainingMsFor(room) > 0 &&
    user.paidRooms?.[broadcasterId] === room.paidStartedAt
  );
}

function canEnterRoom(user, broadcasterId) {
  const room = getRoomState(broadcasterId);
  if (canBroadcast(user) && user.id === broadcasterId) return true;
  if (room.mode === 'free') return true;
  return hasPaidAccess(user, broadcasterId);
}

function requireLiveKitConfig() {
  if (!config.livekitUrl || !config.livekitApiKey || !config.livekitApiSecret) {
    const error = new Error('LiveKit nie je nastaveny. Vypln LIVEKIT_URL, LIVEKIT_API_KEY a LIVEKIT_API_SECRET.');
    error.statusCode = 503;
    throw error;
  }
}

function addCredit(userId, amountCents) {
  const users = readUsers();
  const user = users.find((item) => item.id === userId);
  if (!user) return false;
  user.creditBalanceCents = Number(user.creditBalanceCents || 0) + Number(amountCents || 0);
  writeUsers(users);
  appendTransaction({
    type: 'topup',
    userId: user.id,
    userEmail: user.email,
    userNickname: user.nickname,
    amountCents: Number(amountCents || 0),
    balanceAfterCents: user.creditBalanceCents
  });
  emitUserUpdate(user.id);
  return true;
}

function addCreditOnce(checkoutSession) {
  if (processedStripeSessions.has(checkoutSession.id)) return false;
  const { type, userId, amountCents } = checkoutSession.metadata || {};
  if (type !== 'credit_topup' || !userId || !amountCents) return false;
  processedStripeSessions.add(checkoutSession.id);
  return addCredit(userId, Number(amountCents));
}

function chargeCreditForRoom(userId, broadcasterId) {
  const users = readUsers();
  const user = users.find((item) => item.id === userId);
  const broadcaster = users.find((item) => item.id === broadcasterId && canBroadcast(item));
  if (!user || !broadcaster) {
    const error = new Error('Pouzivatel alebo vysielajuci neexistuje.');
    error.statusCode = 404;
    throw error;
  }

  const room = getRoomState(broadcasterId);
  if (canBroadcast(user) && user.id === broadcasterId) return user;
  if (isCreditBypassAdmin(user)) return user;
  if (room.mode === 'free') return user;
  if (!room.paidStartedAt || !room.paidEndsAt) {
    const error = new Error('Plateny odpocet este nebol spusteny. Pockaj, kym ho vysielajuci spusti.');
    error.statusCode = 402;
    throw error;
  }
  if (hasPaidAccess(user, broadcasterId)) return user;

  const priceCents = priceCentsFor(room);
  if (!priceCents) {
    const error = new Error('Do platenej miestnosti sa uz neda vstupit. Pockaj na bezplatny rezim.');
    error.statusCode = 402;
    throw error;
  }

  const balance = Number(user.creditBalanceCents || 0);
  if (balance < priceCents) {
    const error = new Error(`Nemas dost kreditu. Aktualny vstup stoji ${(priceCents / 100).toFixed(0)} EUR.`);
    error.statusCode = 402;
    error.balanceCents = balance;
    error.priceCents = priceCents;
    throw error;
  }

  user.creditBalanceCents = balance - priceCents;
  user.paidRooms = user.paidRooms || {};
  user.paidRooms[broadcasterId] = room.paidStartedAt;
  room.purchaseCount = Number(room.purchaseCount || 0) + 1;
  const purchaseOrder = room.purchaseCount;
  const broadcasterEarningCents = purchaseOrder === 1
    ? Math.max(0, priceCents - 100)
    : Math.round(priceCents * 0.5);
  const platformFeeCents = priceCents - broadcasterEarningCents;
  broadcaster.creditBalanceCents = Number(broadcaster.creditBalanceCents || 0) + broadcasterEarningCents;
  writeUsers(users);
  appendTransaction({
    type: 'spend',
    userId: user.id,
    userEmail: user.email,
    userNickname: user.nickname,
    broadcasterId: broadcaster.id,
    broadcasterNickname: broadcaster.nickname,
    amountCents: priceCents,
    broadcasterEarningCents,
    platformFeeCents,
    purchaseOrder,
    broadcasterBalanceAfterCents: broadcaster.creditBalanceCents,
    balanceAfterCents: user.creditBalanceCents,
    paidStartedAt: room.paidStartedAt,
    paidEndsAt: room.paidEndsAt,
    remainingMsAtPurchase: remainingMsFor(room)
  });
  emitUserUpdate(user.id);
  emitUserUpdate(broadcaster.id);
  emitBroadcasters();
  return user;
}

function emitBroadcasters() {
  const broadcasters = readUsers()
    .filter(canBroadcast)
    .map(publicBroadcaster)
    .sort((a, b) => Number(b.online) - Number(a.online) || a.nickname.localeCompare(b.nickname));
  io.emit('broadcasters:update', broadcasters);
}

app.post('/api/stripe/webhook', express.raw({ type: 'application/json' }), (req, res) => {
  if (!stripe || !config.stripeWebhookSecret) {
    return res.status(503).send('Stripe webhook nie je nastaveny.');
  }

  let event;
  try {
    event = stripe.webhooks.constructEvent(
      req.body,
      req.headers['stripe-signature'],
      config.stripeWebhookSecret
    );
  } catch (error) {
    return res.status(400).send(`Webhook podpis nesedi: ${error.message}`);
  }

  if (event.type === 'checkout.session.completed') {
    const checkoutSession = event.data.object;
    addCreditOnce(checkoutSession);
  }

  res.json({ received: true });
});

app.use(cors({ origin: config.appBaseUrl, credentials: true }));
app.use(express.json({ limit: '4mb' }));
app.use(cookieParser());
app.get('/peter8205admin', (req, res) => {
  res.sendFile(path.join(publicDir, 'admin.html'));
});
app.use(express.static(publicDir));

app.post('/api/auth/register', (req, res) => {
  const email = normalizeEmail(req.body?.email);
  const nickname = String(req.body?.nickname || '').trim();
  const password = String(req.body?.password || '');
  const confirmPassword = String(req.body?.confirmPassword || '');

  if (!email || !email.includes('@')) return res.status(400).json({ error: 'Zadaj platny e-mail.' });
  if (nickname.length < 2) return res.status(400).json({ error: 'Prezyvka musi mat aspon 2 znaky.' });
  if (password.length < 8) return res.status(400).json({ error: 'Heslo musi mat aspon 8 znakov.' });
  if (password !== confirmPassword) return res.status(400).json({ error: 'Hesla sa nezhoduju.' });

  const users = readUsers();
  if (users.some((user) => user.email === email)) {
    return res.status(409).json({ error: 'Pouzivatel s tymto e-mailom uz existuje.' });
  }

  const user = {
    id: crypto.randomUUID(),
    email,
    nickname,
    passwordHash: hashPassword(password),
    role: 'viewer',
    previewImage: null,
    creditBalanceCents: 0,
    paidRooms: {},
    createdAt: new Date().toISOString()
  };

  users.push(user);
  writeUsers(users);
  setSessionCookie(res, user);
  res.status(201).json({ user: publicUser(user) });
});

app.post('/api/auth/login', (req, res) => {
  const email = normalizeEmail(req.body?.email);
  const password = String(req.body?.password || '');
  const user = readUsers().find((item) => item.email === email);

  if (!user || !verifyPassword(password, user.passwordHash)) {
    return res.status(401).json({ error: 'E-mail alebo heslo nesedi.' });
  }

  setSessionCookie(res, user);
  res.json({ user: publicUser(user) });
});

app.post('/api/auth/logout', requireAuth, (req, res) => {
  sessions.delete(req.user.id);
  res.clearCookie('livecam_session');
  res.json({ ok: true });
});

app.get('/api/me', (req, res) => {
  const user = authFromRequest(req);
  res.json({ user: publicUser(user) });
});

app.get('/api/broadcasters', (req, res) => {
  const broadcasters = readUsers()
    .filter(canBroadcast)
    .map(publicBroadcaster)
    .sort((a, b) => Number(b.online) - Number(a.online) || a.nickname.localeCompare(b.nickname));
  res.json({ broadcasters });
});

app.post('/api/broadcaster/preview', requireAuth, (req, res) => {
  if (!canBroadcast(req.user)) {
    return res.status(403).json({ error: 'Nahladovy obrazok moze nahrat iba vysielajuci.' });
  }

  const previewImage = String(req.body?.previewImage || '');
  if (!previewImage.startsWith('data:image/')) {
    return res.status(400).json({ error: 'Nahraj obrazok vo formate JPG, PNG alebo WebP.' });
  }
  if (previewImage.length > 3_500_000) {
    return res.status(400).json({ error: 'Obrazok je prilis velky. Pouzi mensi subor.' });
  }

  const users = readUsers();
  const user = users.find((item) => item.id === req.user.id);
  user.previewImage = previewImage;
  writeUsers(users);
  emitBroadcasters();
  res.json({ user: publicUser(user) });
});

app.get('/api/room/state/:broadcasterId', (req, res) => {
  const broadcaster = findBroadcasterById(req.params.broadcasterId);
  if (!broadcaster) return res.status(404).json({ error: 'Vysielajuci neexistuje.' });
  res.json({ room: serializeRoom(getRoomState(broadcaster.id)) });
});

app.post('/api/room/mode', requireAuth, (req, res) => {
  if (!canBroadcast(req.user)) {
    return res.status(403).json({ error: 'Len vysielajuci moze prepnut rezim miestnosti.' });
  }

  const mode = req.body?.mode === 'paid' ? 'paid' : 'free';
  const room = getRoomState(req.user.id);
  room.mode = mode;
  room.updatedAt = new Date().toISOString();
  room.paidStartedAt = null;
  room.paidEndsAt = null;
  room.purchaseCount = 0;
  room.pricingOptions = normalizePricingOptions(req.body?.pricingOptions || room.pricingOptions);
  if (mode === 'paid') {
    const requestedMinutes = Number(req.body?.countdownMinutes || room.countdownMinutes || 5);
    room.countdownMinutes = Math.max(minCountdownMinutes, Math.min(maxCountdownMinutes, Math.round(requestedMinutes)));
  }

  io.to(roomNameFor(req.user.id)).emit('room:state', serializeRoom(room));
  emitBroadcasters();
  res.json({ room: serializeRoom(room) });
});

app.post('/api/room/countdown/start', requireAuth, (req, res) => {
  if (!canBroadcast(req.user)) {
    return res.status(403).json({ error: 'Len vysielajuci moze spustit odpocet.' });
  }

  const room = getRoomState(req.user.id);
  if (room.mode !== 'paid') {
    return res.status(400).json({ error: 'Najprv prepni miestnost na platenu.' });
  }

  const requestedMinutes = Number(req.body?.countdownMinutes || room.countdownMinutes || 5);
  const countdownMinutes = Math.max(minCountdownMinutes, Math.min(maxCountdownMinutes, Math.round(requestedMinutes)));
  room.countdownMinutes = countdownMinutes;
  room.pricingOptions = normalizePricingOptions(req.body?.pricingOptions || room.pricingOptions);
  room.purchaseCount = 0;
  room.paidStartedAt = new Date().toISOString();
  room.paidEndsAt = new Date(Date.now() + countdownMinutes * 60 * 1000).toISOString();
  room.updatedAt = room.paidStartedAt;

  io.to(roomNameFor(req.user.id)).emit('room:state', serializeRoom(room));
  emitBroadcasters();
  res.json({ room: serializeRoom(room) });
});

app.post('/api/room/external-stream', requireAuth, (req, res) => {
  if (!canBroadcast(req.user)) {
    return res.status(403).json({ error: 'Len vysielajuci moze pridat externy stream.' });
  }

  const room = getRoomState(req.user.id);
  room.externalStream = normalizeExternalStreamUrl(req.body?.streamUrl);
  if (room.externalStream) {
    const freeMinutes = normalizeScheduleMinutes(req.body?.freeMinutes, room.externalSchedule?.freeMinutes || 5);
    const paidMinutes = normalizeScheduleMinutes(req.body?.paidMinutes, room.externalSchedule?.paidMinutes || room.countdownMinutes || 5);
    room.externalSchedule = {
      freeMinutes,
      paidMinutes,
      repeat: Boolean(req.body?.repeat),
      phase: 'free',
      phaseStartedAt: null,
      phaseEndsAt: null
    };
    startExternalFreePhase(room);
  } else {
    room.externalSchedule = null;
    room.mode = 'free';
    room.paidStartedAt = null;
    room.paidEndsAt = null;
    room.purchaseCount = 0;
  }
  room.updatedAt = new Date().toISOString();

  io.to(roomNameFor(req.user.id)).emit('room:state', serializeRoom(room));
  emitBroadcasters();
  res.json({ broadcaster: publicBroadcaster(req.user), room: serializeRoom(room) });
});

app.get('/api/admin/users', requireAdminToken, (req, res) => {
  res.json({ users: readUsers().map(publicUser) });
});

app.get('/api/admin/transactions', requireAdminToken, (req, res) => {
  res.json({ transactions: readTransactions().slice().reverse() });
});

app.patch('/api/admin/users/:id/role', requireAdminToken, (req, res) => {
  const role = req.body?.role === 'broadcaster' ? 'broadcaster' : 'viewer';
  const users = readUsers();
  const user = users.find((item) => item.id === req.params.id);
  if (!user) return res.status(404).json({ error: 'Pouzivatel neexistuje.' });

  user.role = role;
  user.previewImage = user.previewImage || null;
  user.creditBalanceCents = Number(user.creditBalanceCents || 0);
  user.paidRooms = user.paidRooms || {};
  writeUsers(users);
  emitBroadcasters();
  res.json({ user: publicUser(user) });
});

app.post('/api/payments/checkout', requireAuth, async (req, res, next) => {
  if (!stripe) return res.status(503).json({ error: 'Stripe nie je nastaveny. Vypln STRIPE_SECRET_KEY v .env.' });

  const amountCents = Math.round(Number(req.body?.amountEuros || 0) * 100);
  if (!Number.isFinite(amountCents) || amountCents < 100 || amountCents > 50000) {
    return res.status(400).json({ error: 'Zadaj sumu kreditu od 1 EUR do 500 EUR.' });
  }

  try {
    const session = await stripe.checkout.sessions.create({
      mode: 'payment',
      success_url: `${config.appBaseUrl}/?payment=credit_success&session_id={CHECKOUT_SESSION_ID}`,
      cancel_url: `${config.appBaseUrl}/?payment=cancelled`,
      client_reference_id: req.user.id,
      customer_email: req.user.email || undefined,
      metadata: {
        type: 'credit_topup',
        userId: req.user.id,
        amountCents: String(amountCents)
      },
      line_items: [
        {
          quantity: 1,
          price_data: {
            currency: config.priceCurrency,
            unit_amount: amountCents,
            product_data: {
              name: 'Dobitie kreditu LiveCam',
              description: `Kredit do penazenky: ${(amountCents / 100).toFixed(2)} EUR`
            }
          }
        }
      ]
    });

    res.json({ url: session.url });
  } catch (error) {
    next(error);
  }
});

app.post('/api/payments/verify-session', requireAuth, async (req, res, next) => {
  if (!stripe) return res.status(503).json({ error: 'Stripe nie je nastaveny.' });

  try {
    const checkoutSession = await stripe.checkout.sessions.retrieve(req.body?.sessionId);
    const belongsToUser = checkoutSession.client_reference_id === req.user.id;
    const isPaid = checkoutSession.payment_status === 'paid';

    if (belongsToUser && isPaid) {
      addCreditOnce(checkoutSession);
    }

    const freshUser = findUserById(req.user.id);
    res.json({
      user: publicUser(freshUser)
    });
  } catch (error) {
    next(error);
  }
});

app.post('/api/room/external-enter', requireAuth, (req, res, next) => {
  try {
    const broadcaster = findBroadcasterById(req.body?.broadcasterId);
    if (!broadcaster) return res.status(404).json({ error: 'Vysielajuci neexistuje.' });

    const room = getRoomState(broadcaster.id);
    if (!room.externalStream?.embedUrl) {
      return res.status(400).json({ error: 'Vysielajuci nema nastaveny externy stream.' });
    }

    const chargedUser = chargeCreditForRoom(req.user.id, broadcaster.id);
    res.json({
      broadcaster: publicBroadcaster(broadcaster),
      user: publicUser(chargedUser),
      paid: hasPaidAccess(chargedUser, broadcaster.id)
    });
  } catch (error) {
    next(error);
  }
});

app.post('/api/livekit/token', requireAuth, async (req, res, next) => {
  try {
    requireLiveKitConfig();

    const broadcaster = findBroadcasterById(req.body?.broadcasterId);
    if (!broadcaster) return res.status(404).json({ error: 'Vysielajuci neexistuje.' });
    const chargedUser = chargeCreditForRoom(req.user.id, broadcaster.id);

    const canPublish = canBroadcast(chargedUser) && chargedUser.id === broadcaster.id;
    const livekitIdentity = `${chargedUser.id}:${crypto.randomUUID()}`;
    const livekitRoom = roomNameFor(broadcaster.id);
    const token = new AccessToken(config.livekitApiKey, config.livekitApiSecret, {
      identity: livekitIdentity,
      name: chargedUser.nickname,
      ttl: '2h'
    });

    token.addGrant({
      room: livekitRoom,
      roomJoin: true,
      canPublish,
      canSubscribe: true,
      canPublishData: true
    });

    if (canPublish) {
      broadcasterPresence.add(broadcaster.id);
      emitBroadcasters();
    }

    res.json({
      url: config.livekitUrl,
      room: livekitRoom,
      token: await token.toJwt(),
      identity: livekitIdentity,
      canPublish,
      broadcaster: publicBroadcaster(broadcaster),
      user: publicUser(chargedUser),
      paid: hasPaidAccess(chargedUser, broadcaster.id)
    });
  } catch (error) {
    next(error);
  }
});

io.use((socket, next) => {
  const cookie = socket.handshake.headers.cookie || '';
  const cookieMap = Object.fromEntries(cookie.split(';').map((item) => {
    const [key, ...rest] = item.trim().split('=');
    return [key, decodeURIComponent(rest.join('='))];
  }).filter(([key]) => key));

  const session = decodeSession(cookieMap.livecam_session);
  const user = session?.userId ? findUserById(session.userId) : null;
  const broadcasterId = String(socket.handshake.query.broadcasterId || '');
  if (!user || !sessions.has(user.id)) return next(new Error('Najprv sa prihlas.'));
  if (!findBroadcasterById(broadcasterId)) return next(new Error('Vysielajuci neexistuje.'));
  if (!canEnterRoom(user, broadcasterId)) return next(new Error('Chat je dostupny po zakupeni vstupu.'));

  socket.user = user;
  socket.broadcasterId = broadcasterId;
  next();
});

io.on('connection', (socket) => {
  const roomName = roomNameFor(socket.broadcasterId);
  socket.join(roomName);
  socket.join(`user:${socket.user.id}`);

  if (canBroadcast(socket.user) && socket.user.id === socket.broadcasterId) {
    broadcasterPresence.add(socket.broadcasterId);
    emitBroadcasters();
  } else {
    if (!viewerConnections.has(socket.broadcasterId)) {
      viewerConnections.set(socket.broadcasterId, new Set());
    }
    viewerConnections.get(socket.broadcasterId).add(socket.id);
    emitBroadcasters();
  }

  socket.emit('room:state', serializeRoom(getRoomState(socket.broadcasterId)));
  socket.emit('chat:message', {
    name: 'System',
    text: 'Vitaj v miestnosti vysielajuceho.',
    createdAt: new Date().toISOString()
  });

  socket.on('chat:message', (text) => {
    const freshUser = findUserById(socket.user.id);
    if (!freshUser || !canEnterRoom(freshUser, socket.broadcasterId)) {
      socket.emit('chat:message', {
        name: 'System',
        text: 'Chat je v platenej miestnosti dostupny az po zakupeni vstupu.',
        createdAt: new Date().toISOString()
      });
      return;
    }

    const cleanText = String(text || '').trim().slice(0, 600);
    if (!cleanText) return;

    io.to(roomName).emit('chat:message', {
      name: freshUser.nickname,
      role: freshUser.role,
      text: cleanText,
      createdAt: new Date().toISOString()
    });
  });

  socket.on('disconnect', () => {
    if (canBroadcast(socket.user) && socket.user.id === socket.broadcasterId) {
      broadcasterPresence.delete(socket.broadcasterId);
      emitBroadcasters();
    } else {
      const viewers = viewerConnections.get(socket.broadcasterId);
      if (viewers) {
        viewers.delete(socket.id);
        if (!viewers.size) viewerConnections.delete(socket.broadcasterId);
      }
      emitBroadcasters();
    }
  });
});

setInterval(advanceExternalSchedules, 1000);

app.use((error, req, res, next) => {
  const statusCode = error.statusCode || 500;
  res.status(statusCode).json({ error: error.message || 'Nastala chyba na serveri.' });
});

server.listen(config.port, () => {
  console.log(`LiveCam backend bezi na ${config.appBaseUrl}`);
});
