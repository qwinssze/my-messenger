// Messenger backend. Zero dependencies: Node 22+ (node:sqlite, http, crypto).
// Run: node server.js   (env: PORT=8080, DATA_DIR=./data)
'use strict';
const http = require('node:http');
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const { DatabaseSync } = require('node:sqlite');

const PORT = Number(process.env.PORT || 8080);
const DATA_DIR = path.resolve(process.env.DATA_DIR || path.join(__dirname, 'data'));
const FILES_DIR = path.join(DATA_DIR, 'files');
const MAX_UPLOAD = 50 * 1024 * 1024;
fs.mkdirSync(FILES_DIR, { recursive: true });

const db = new DatabaseSync(path.join(DATA_DIR, 'messenger.db'));
db.exec(`
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS users(
  id INTEGER PRIMARY KEY, username TEXT UNIQUE NOT NULL COLLATE NOCASE,
  display_name TEXT NOT NULL, salt TEXT NOT NULL, pass_hash TEXT NOT NULL,
  bio TEXT DEFAULT '', created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS tokens(token TEXT PRIMARY KEY, user_id INTEGER NOT NULL, created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS chats(
  id INTEGER PRIMARY KEY, type TEXT NOT NULL CHECK(type IN ('private','group','channel')),
  title TEXT, username TEXT UNIQUE COLLATE NOCASE, description TEXT DEFAULT '',
  owner_id INTEGER, created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS members(
  chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
  role TEXT NOT NULL DEFAULT 'member', last_read_id INTEGER NOT NULL DEFAULT 0, joined_at INTEGER NOT NULL,
  PRIMARY KEY(chat_id, user_id));
CREATE TABLE IF NOT EXISTS files(
  id TEXT PRIMARY KEY, owner_id INTEGER NOT NULL, name TEXT, mime TEXT, size INTEGER, created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS messages(
  id INTEGER PRIMARY KEY, chat_id INTEGER NOT NULL, sender_id INTEGER NOT NULL,
  kind TEXT NOT NULL DEFAULT 'text', text TEXT DEFAULT '', file_id TEXT,
  reply_to INTEGER, fwd_name TEXT, created_at INTEGER NOT NULL, edited_at INTEGER, deleted INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS idx_msg_chat ON messages(chat_id, id);
CREATE TABLE IF NOT EXISTS reactions(
  message_id INTEGER NOT NULL, user_id INTEGER NOT NULL, emoji TEXT NOT NULL,
  PRIMARY KEY(message_id, user_id, emoji));
`);

db.exec(`
CREATE TABLE IF NOT EXISTS numbers(
  phone TEXT PRIMARY KEY, tg_id INTEGER UNIQUE NOT NULL, kind TEXT NOT NULL, created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS codes(
  phone TEXT PRIMARY KEY, salt TEXT NOT NULL, code_hash TEXT NOT NULL, expires_at INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
`);
if (!db.prepare('PRAGMA table_info(users)').all().some((c) => c.name === 'phone')) db.exec('ALTER TABLE users ADD COLUMN phone TEXT');
db.exec('CREATE UNIQUE INDEX IF NOT EXISTS idx_users_phone ON users(phone)');

// ---------- helpers ----------
const now = () => Date.now();
const q = (sql) => db.prepare(sql);
class HttpError extends Error { constructor(status, msg) { super(msg); this.status = status; } }
const bad = (m) => new HttpError(400, m);

function newToken() { return crypto.randomBytes(32).toString('hex'); }

const KINDS = new Set(['text', 'photo', 'file', 'voice', 'sticker']);

function publicUser(u) {
  return u && { id: u.id, username: u.username, display_name: u.display_name, bio: u.bio || '' };
}
function userById(id) { return q('SELECT * FROM users WHERE id=?').get(id); }

function memberRow(chatId, userId) {
  return q('SELECT * FROM members WHERE chat_id=? AND user_id=?').get(chatId, userId);
}
function requireMember(chatId, userId) {
  const m = memberRow(chatId, userId);
  if (!m) throw new HttpError(403, 'not a member');
  return m;
}
function chatMemberIds(chatId) {
  return q('SELECT user_id FROM members WHERE chat_id=?').all(chatId).map((r) => r.user_id);
}

function reactionsFor(messageId) {
  const rows = q('SELECT emoji, user_id FROM reactions WHERE message_id=?').all(messageId);
  const out = {};
  for (const r of rows) (out[r.emoji] ||= []).push(r.user_id);
  return out;
}
function messageView(m) {
  if (!m) return null;
  const f = m.file_id ? q('SELECT id,name,mime,size FROM files WHERE id=?').get(m.file_id) : null;
  let reply = null;
  if (m.reply_to) {
    const r = q('SELECT id,sender_id,kind,text,deleted FROM messages WHERE id=?').get(m.reply_to);
    if (r && !r.deleted) reply = { id: r.id, sender_id: r.sender_id, kind: r.kind, text: (r.text || '').slice(0, 120) };
  }
  return {
    id: m.id, chat_id: m.chat_id, sender_id: m.sender_id, kind: m.kind,
    text: m.deleted ? '' : m.text, file: m.deleted ? null : f, reply_to: reply,
    forwarded_from: m.fwd_name || null, created_at: m.created_at, edited_at: m.edited_at,
    deleted: !!m.deleted, reactions: m.deleted ? {} : reactionsFor(m.id),
  };
}

function chatView(c, userId) {
  const m = memberRow(c.id, userId);
  const last = q('SELECT * FROM messages WHERE chat_id=? AND deleted=0 ORDER BY id DESC LIMIT 1').get(c.id);
  const unread = q('SELECT COUNT(*) n FROM messages WHERE chat_id=? AND id>? AND sender_id<>? AND deleted=0')
    .get(c.id, m ? m.last_read_id : 0, userId).n;
  let title = c.title, peer = null;
  if (c.type === 'private') {
    const other = q('SELECT user_id FROM members WHERE chat_id=? AND user_id<>?').get(c.id, userId);
    peer = publicUser(userById(other ? other.user_id : userId)); // chat with self = "Saved Messages"
    title = other ? peer.display_name : 'Saved Messages';
  }
  return {
    id: c.id, type: c.type, title, username: c.username, description: c.description,
    owner_id: c.owner_id, peer, role: m ? m.role : null,
    members_count: q('SELECT COUNT(*) n FROM members WHERE chat_id=?').get(c.id).n,
    unread, last_message: messageView(last), updated_at: last ? last.created_at : c.created_at,
  };
}

// ---------- realtime (Server-Sent Events) ----------
const streams = new Map(); // userId -> Set(res)
function emitTo(userIds, event, data) {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const id of new Set(userIds)) for (const res of streams.get(id) || []) res.write(payload);
}
function emitChat(chatId, event, data) { emitTo(chatMemberIds(chatId), event, data); }

// ---------- core operations ----------
function createMessage(chatId, senderId, { kind = 'text', text = '', file_id = null, reply_to = null, fwd_name = null }) {
  const chat = q('SELECT * FROM chats WHERE id=?').get(chatId);
  if (!chat) throw new HttpError(404, 'chat not found');
  const m = requireMember(chatId, senderId);
  if (chat.type === 'channel' && m.role === 'member') throw new HttpError(403, 'only admins can post in channels');
  if (!KINDS.has(kind)) throw bad('bad kind');
  text = String(text || '');
  if (text.length > 4096) throw bad('text too long (max 4096)');
  if (kind === 'text' && !text.trim()) throw bad('empty message');
  if (['photo', 'file', 'voice'].includes(kind)) {
    if (!file_id || !q('SELECT 1 FROM files WHERE id=?').get(file_id)) throw bad('file_id required');
  } else file_id = null;
  if (kind === 'sticker' && !text) throw bad('sticker needs text (emoji)');
  if (reply_to) {
    const r = q('SELECT chat_id FROM messages WHERE id=?').get(reply_to);
    if (!r || r.chat_id !== chatId) throw bad('bad reply_to');
  }
  const info = q('INSERT INTO messages(chat_id,sender_id,kind,text,file_id,reply_to,fwd_name,created_at) VALUES(?,?,?,?,?,?,?,?)')
    .run(chatId, senderId, kind, text, file_id, reply_to || null, fwd_name, now());
  const id = Number(info.lastInsertRowid);
  q('UPDATE members SET last_read_id=MAX(last_read_id,?) WHERE chat_id=? AND user_id=?').run(id, chatId, senderId);
  const view = messageView(q('SELECT * FROM messages WHERE id=?').get(id));
  emitChat(chatId, 'message', view);
  return view;
}

function getOwnMessage(id, userId, allowAdmin = false) {
  const m = q('SELECT * FROM messages WHERE id=? AND deleted=0').get(id);
  if (!m) throw new HttpError(404, 'message not found');
  const mem = requireMember(m.chat_id, userId);
  if (m.sender_id !== userId && !(allowAdmin && mem.role !== 'member')) throw new HttpError(403, 'not your message');
  return m;
}

function makeChat(type, title, ownerId, memberIds, username, description) {
  if (username && !/^[a-zA-Z][a-zA-Z0-9_]{4,31}$/.test(username)) throw bad('bad public username (5-32 chars)');
  if (username && q('SELECT 1 FROM chats WHERE username=?').get(username)) throw new HttpError(409, 'username taken');
  const info = q('INSERT INTO chats(type,title,username,description,owner_id,created_at) VALUES(?,?,?,?,?,?)')
    .run(type, title, username || null, description || '', ownerId, now());
  const id = Number(info.lastInsertRowid);
  const ins = q('INSERT OR IGNORE INTO members(chat_id,user_id,role,joined_at) VALUES(?,?,?,?)');
  ins.run(id, ownerId, 'owner', now());
  for (const uid of memberIds) if (userById(uid)) ins.run(id, uid, 'member', now());
  return id;
}

// ---------- Telegram bot: virtual numbers + login codes ----------
const BOT_TOKEN = process.env.BOT_TOKEN || '';
let BOT_USERNAME = (process.env.BOT_USERNAME || '').replace(/^@/, '');
const PUBLIC_URL = (process.env.PUBLIC_URL || process.env.RENDER_EXTERNAL_URL || '').replace(/\/+$/, '');
const TG_SECRET = BOT_TOKEN ? crypto.createHash('sha256').update('wh:' + BOT_TOKEN).digest('hex').slice(0, 48) : 'dev';
const TG_PATH = '/tg/' + TG_SECRET;
const AUTH_RATE_LIMIT = Number(process.env.AUTH_RATE_LIMIT || 20);
const CODE_COOLDOWN_MS = Number(process.env.CODE_COOLDOWN_MS ?? 30000);
const outbox = []; // dev mode (no BOT_TOKEN): messages "sent" by the bot land here

const rnd = (n) => crypto.randomInt(n);
const rdigits = (n) => Array.from({ length: n }, () => rnd(10)).join('');
const pick = (a) => a[rnd(a.length)];
const NUMBER_KINDS = {
  us: { label: '🇺🇸 США (+1)', cc: '1', gen: () => '1' + (2 + rnd(8)) + rdigits(2) + (2 + rnd(8)) + rdigits(6) },
  gb: { label: '🇬🇧 Великобритания (+44)', cc: '44', gen: () => '447' + rdigits(9) },
  de: { label: '🇩🇪 Германия (+49)', cc: '49', gen: () => '4915' + rnd(10) + rdigits(8) },
  ua: { label: '🇺🇦 Украина (+380)', cc: '380', gen: () => '380' + pick(['50', '63', '66', '67', '68', '73', '93', '95', '96', '97', '98', '99']) + rdigits(7) },
};

function fmtPhone(d) {
  if (!d) return '';
  if (d.length === 11 && d[0] === '1') return `+1 (${d.slice(1, 4)}) ${d.slice(4, 7)}-${d.slice(7)}`;
  const k = Object.values(NUMBER_KINDS).find((x) => x.cc !== '1' && d.startsWith(x.cc));
  if (!k) return '+' + d;
  return `+${k.cc} ` + d.slice(k.cc.length).replace(/(\d{3})(?=\d)/g, '$1 ');
}
function normPhone(s) {
  let d = String(s || '').replace(/\D/g, '');
  if (d.startsWith('00')) d = d.slice(2);
  if (d.length === 10) d = '1' + d;
  return d;
}

async function tg(method, payload) {
  if (!BOT_TOKEN) {
    outbox.push({ method, payload });
    if (outbox.length > 200) outbox.shift();
    if (process.env.NODE_ENV !== 'test') console.log('[bot-dev]', method, JSON.stringify(payload));
    return { ok: true, result: {} };
  }
  try {
    const r = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/${method}`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload),
    });
    const d = await r.json().catch(() => ({}));
    if (!d.ok) console.error('telegram', method, d.description || r.status);
    return d;
  } catch (e) {
    console.error('telegram', method, 'network error');
    return { ok: false };
  }
}
const sendText = (chat, text, extra = {}) => tg('sendMessage', { chat_id: chat, text, parse_mode: 'HTML', ...extra });

function numberText(phone) {
  return `Ваш виртуальный номер:\n<code>${fmtPhone(phone)}</code>\n\nВведите его на экране входа в мессенджере. Код для входа я пришлю сюда.` +
    (PUBLIC_URL ? `\n\nМессенджер: ${PUBLIC_URL}` : '');
}
const myNumber = (tgId) => db.prepare('SELECT phone FROM numbers WHERE tg_id=?').get(tgId);

async function botMenu(chatId, fromId) {
  const mine = myNumber(fromId);
  if (mine) return sendText(chatId, numberText(mine.phone));
  return sendText(chatId, 'Привет! Я выдаю виртуальный номер для входа в мессенджер. Бесплатно, один номер на один аккаунт Telegram.\n\nВыберите тип номера:', {
    reply_markup: { inline_keyboard: Object.entries(NUMBER_KINDS).map(([k, v]) => [{ text: v.label, callback_data: 'num:' + k }]) },
  });
}
async function issueNumber(chatId, fromId, kind) {
  if (myNumber(fromId)) return sendText(chatId, numberText(myNumber(fromId).phone));
  const K = NUMBER_KINDS[kind];
  if (!K) return botMenu(chatId, fromId);
  for (let i = 0; i < 50; i++) {
    const phone = K.gen();
    try {
      db.prepare('INSERT INTO numbers(phone,tg_id,kind,created_at) VALUES(?,?,?,?)').run(phone, fromId, kind, now());
      return sendText(chatId, numberText(phone));
    } catch { if (myNumber(fromId)) break; }
  }
  const mine = myNumber(fromId);
  return mine ? sendText(chatId, numberText(mine.phone)) : sendText(chatId, 'Не удалось выдать номер, попробуйте ещё раз: /start');
}

async function handleUpdate(u) {
  const cb = u && u.callback_query, msg = u && u.message;
  if (cb && cb.message && cb.message.chat.type === 'private') {
    await tg('answerCallbackQuery', { callback_query_id: cb.id });
    const data = String(cb.data || '');
    if (data.startsWith('num:')) await issueNumber(cb.message.chat.id, cb.from.id, data.slice(4));
    return;
  }
  if (msg && msg.from && msg.chat && msg.chat.type === 'private') await botMenu(msg.chat.id, msg.from.id);
}

const codeHash = (phone, code, salt) => crypto.createHash('sha256').update(`${salt}:${phone}:${code}`).digest('hex');
const sendLog = new Map(); // phone -> timestamps of recently sent codes
async function sendLoginCode(phone) {
  const n = db.prepare('SELECT tg_id FROM numbers WHERE phone=?').get(phone);
  if (!n) throw new HttpError(404, 'Такого номера нет. Получите номер в Telegram-боте.');
  const t = now();
  const log = (sendLog.get(phone) || []).filter((x) => t - x < 3600_000);
  if (log.length && t - log[log.length - 1] < CODE_COOLDOWN_MS) throw new HttpError(429, 'Подождите немного перед повторной отправкой кода');
  if (log.length >= 10) throw new HttpError(429, 'Слишком много кодов, попробуйте позже');
  const code = String(crypto.randomInt(100000, 1000000));
  const salt = crypto.randomBytes(8).toString('hex');
  db.prepare('INSERT OR REPLACE INTO codes(phone,salt,code_hash,expires_at,attempts) VALUES(?,?,?,?,0)').run(phone, salt, codeHash(phone, code, salt), t + 5 * 60_000);
  const r = await sendText(n.tg_id, `Код для входа: <code>${code}</code>\nДействует 5 минут. Никому его не сообщайте.`);
  if (!r.ok) {
    db.prepare('DELETE FROM codes WHERE phone=?').run(phone);
    throw new HttpError(502, 'Не удалось отправить код. Откройте бота в Telegram и нажмите /start');
  }
  log.push(t); sendLog.set(phone, log);
}

function userByPhone(phone) { return db.prepare('SELECT * FROM users WHERE phone=?').get(phone); }
function createUserForPhone(phone, name) {
  let username;
  for (;;) { username = 'user' + rdigits(8); if (!db.prepare('SELECT 1 FROM users WHERE username=?').get(username)) break; }
  const info = db.prepare("INSERT INTO users(username,display_name,salt,pass_hash,created_at,phone) VALUES(?,?,'','',?,?)").run(username, name, now(), phone);
  const uid = Number(info.lastInsertRowid);
  makeChat('private', null, uid, []); // "Saved Messages"
  return userById(uid);
}
const meView = (u) => ({ ...publicUser(u), phone: fmtPhone(u.phone) });

async function initBot() {
  if (!BOT_TOKEN) { console.warn('WARNING: BOT_TOKEN is not set. Bot runs in dev mode, login codes are printed to the console.'); return; }
  const me = await tg('getMe', {});
  if (me.ok && me.result) BOT_USERNAME = me.result.username || BOT_USERNAME;
  if (!PUBLIC_URL) { console.warn('WARNING: PUBLIC_URL is not set, webhook not registered'); return; }
  const r = await tg('setWebhook', { url: PUBLIC_URL + TG_PATH, secret_token: TG_SECRET, allowed_updates: ['message', 'callback_query'] });
  console.log('Bot @' + BOT_USERNAME + ', webhook ' + (r.ok ? 'registered' : 'FAILED'));
}

// ---------- routing ----------
const routes = [];
function route(method, pattern, handler, { auth = true, raw = false } = {}) {
  const keys = [];
  const re = new RegExp('^' + pattern.replace(/:(\w+)/g, (_, k) => { keys.push(k); return '([^/]+)'; }) + '$');
  routes.push({ method, re, keys, handler, auth, raw });
}
const esc = (s) => String(s).replace(/[\\%_]/g, (c) => '\\' + c);
const intParam = (v) => { const n = Number(v); if (!Number.isInteger(n) || n <= 0) throw bad('bad id'); return n; };

route('GET', '/api/config', () => ({ bot_username: BOT_USERNAME, dev: !BOT_TOKEN }), { auth: false });

route('POST', '/api/auth/request', async (ctx) => {
  const phone = normPhone(ctx.body.phone);
  if (phone.length < 8) throw bad('Введите номер полностью');
  await sendLoginCode(phone);
  return { ok: true, is_new: !userByPhone(phone) };
}, { auth: false });

route('POST', '/api/auth/verify', (ctx) => {
  const phone = normPhone(ctx.body.phone);
  const code = String(ctx.body.code || '').replace(/\D/g, '');
  const row = db.prepare('SELECT * FROM codes WHERE phone=?').get(phone);
  if (!row || row.expires_at < now()) throw bad('Код истёк или не запрашивался. Запросите новый.');
  let user = userByPhone(phone);
  const name = String(ctx.body.display_name || '').trim().slice(0, 64);
  if (!user && !name) throw bad('Введите имя');
  if (row.attempts >= 5) { db.prepare('DELETE FROM codes WHERE phone=?').run(phone); throw bad('Слишком много попыток. Запросите новый код.'); }
  const a = Buffer.from(codeHash(phone, code, row.salt), 'hex'), b = Buffer.from(row.code_hash, 'hex');
  if (!crypto.timingSafeEqual(a, b)) {
    db.prepare('UPDATE codes SET attempts=attempts+1 WHERE phone=?').run(phone);
    throw new HttpError(401, 'Неверный код');
  }
  db.prepare('DELETE FROM codes WHERE phone=?').run(phone);
  if (!user) user = createUserForPhone(phone, name);
  const token = newToken();
  q('INSERT INTO tokens VALUES(?,?,?)').run(token, user.id, now());
  return { token, user: meView(user) };
}, { auth: false });

route('POST', '/api/logout', (ctx) => { q('DELETE FROM tokens WHERE token=?').run(ctx.token); return { ok: true }; });
route('GET', '/api/me', (ctx) => ({ user: meView(userById(ctx.userId)) }));
route('PUT', '/api/me', (ctx) => {
  const { display_name, bio, username } = ctx.body;
  if (display_name !== undefined) {
    const n = String(display_name).trim().slice(0, 64);
    if (!n) throw bad('display_name empty');
    q('UPDATE users SET display_name=? WHERE id=?').run(n, ctx.userId);
  }
  if (username !== undefined) {
    if (!/^[a-zA-Z][a-zA-Z0-9_]{2,31}$/.test(username)) throw bad('username: 3-32 chars, letters/digits/_, starts with a letter');
    const taken = q('SELECT id FROM users WHERE username=?').get(username);
    if (taken && taken.id !== ctx.userId) throw new HttpError(409, 'username taken');
    q('UPDATE users SET username=? WHERE id=?').run(username, ctx.userId);
  }
  if (bio !== undefined) q('UPDATE users SET bio=? WHERE id=?').run(String(bio).slice(0, 200), ctx.userId);
  return { user: meView(userById(ctx.userId)) };
});

route('GET', '/api/users/search', (ctx) => {
  const s = String(ctx.query.get('q') || '').trim();
  if (s.length < 2) return { users: [] };
  const rows = q("SELECT * FROM users WHERE (username LIKE ? ESCAPE '\\' OR display_name LIKE ? ESCAPE '\\') AND id<>? LIMIT 20")
    .all(esc(s) + '%', '%' + esc(s) + '%', ctx.userId);
  return { users: rows.map(publicUser) };
});
route('GET', '/api/users/:id', (ctx) => {
  const u = userById(intParam(ctx.params.id));
  if (!u) throw new HttpError(404, 'user not found');
  return { user: publicUser(u) };
});

route('GET', '/api/chats', (ctx) => {
  const rows = q('SELECT c.* FROM chats c JOIN members m ON m.chat_id=c.id WHERE m.user_id=?').all(ctx.userId);
  const chats = rows.map((c) => chatView(c, ctx.userId)).sort((a, b) => b.updated_at - a.updated_at);
  return { chats };
});

route('POST', '/api/chats/private', (ctx) => {
  const other = intParam(ctx.body.user_id);
  if (!userById(other)) throw new HttpError(404, 'user not found');
  const existing = other === ctx.userId
    ? q(`SELECT c.id FROM chats c JOIN members m ON m.chat_id=c.id WHERE c.type='private' AND m.user_id=?
         AND (SELECT COUNT(*) FROM members WHERE chat_id=c.id)=1`).get(ctx.userId)
    : q(`SELECT c.id FROM chats c WHERE c.type='private'
         AND EXISTS(SELECT 1 FROM members WHERE chat_id=c.id AND user_id=?)
         AND EXISTS(SELECT 1 FROM members WHERE chat_id=c.id AND user_id=?)`).get(ctx.userId, other);
  const id = existing ? existing.id : makeChat('private', null, ctx.userId, [other]);
  if (!existing) emitTo([ctx.userId, other], 'chat', { id });
  return { chat: chatView(q('SELECT * FROM chats WHERE id=?').get(id), ctx.userId) };
});

route('POST', '/api/chats', (ctx) => {
  const { type, title, member_ids = [], username, description } = ctx.body;
  if (!['group', 'channel'].includes(type)) throw bad('type must be group or channel');
  const t = String(title || '').trim().slice(0, 128);
  if (!t) throw bad('title required');
  if (!Array.isArray(member_ids)) throw bad('member_ids must be an array');
  const id = makeChat(type, t, ctx.userId, member_ids.map(Number).filter(Boolean), username, description);
  emitChat(id, 'chat', { id });
  return { chat: chatView(q('SELECT * FROM chats WHERE id=?').get(id), ctx.userId) };
});

route('GET', '/api/chats/search', (ctx) => {
  const s = String(ctx.query.get('q') || '').trim();
  if (s.length < 2) return { chats: [] };
  const rows = q(`SELECT * FROM chats WHERE type<>'private' AND username IS NOT NULL AND (username LIKE ? ESCAPE '\\' OR title LIKE ? ESCAPE '\\') LIMIT 20`)
    .all(esc(s) + '%', '%' + esc(s) + '%');
  return { chats: rows.map((c) => chatView(c, ctx.userId)) };
});

route('GET', '/api/chats/:id', (ctx) => {
  const c = q('SELECT * FROM chats WHERE id=?').get(intParam(ctx.params.id));
  if (!c) throw new HttpError(404, 'chat not found');
  requireMember(c.id, ctx.userId);
  return { chat: chatView(c, ctx.userId) };
});

route('GET', '/api/chats/:id/members', (ctx) => {
  const id = intParam(ctx.params.id);
  requireMember(id, ctx.userId);
  const rows = q('SELECT u.*, m.role FROM members m JOIN users u ON u.id=m.user_id WHERE m.chat_id=? ORDER BY m.joined_at').all(id);
  return { members: rows.map((r) => ({ ...publicUser(r), role: r.role })) };
});

route('POST', '/api/chats/:id/join', (ctx) => {
  const c = q('SELECT * FROM chats WHERE id=?').get(intParam(ctx.params.id));
  if (!c || c.type === 'private' || !c.username) throw new HttpError(404, 'public chat not found');
  q('INSERT OR IGNORE INTO members(chat_id,user_id,role,joined_at) VALUES(?,?,?,?)').run(c.id, ctx.userId, 'member', now());
  emitChat(c.id, 'chat', { id: c.id });
  return { chat: chatView(c, ctx.userId) };
});

route('POST', '/api/chats/:id/leave', (ctx) => {
  const id = intParam(ctx.params.id);
  const c = q('SELECT * FROM chats WHERE id=?').get(id);
  if (!c || c.type === 'private') throw bad('cannot leave this chat');
  const m = requireMember(id, ctx.userId);
  const others = chatMemberIds(id);
  q('DELETE FROM members WHERE chat_id=? AND user_id=?').run(id, ctx.userId);
  if (m.role === 'owner') {
    const next = q("SELECT user_id FROM members WHERE chat_id=? ORDER BY role='admin' DESC, joined_at LIMIT 1").get(id);
    if (next) {
      q("UPDATE members SET role='owner' WHERE chat_id=? AND user_id=?").run(id, next.user_id);
      q('UPDATE chats SET owner_id=? WHERE id=?').run(next.user_id, id);
    }
  }
  emitTo(others, 'chat', { id });
  return { ok: true };
});

route('POST', '/api/chats/:id/members', (ctx) => {
  const id = intParam(ctx.params.id);
  const c = q('SELECT * FROM chats WHERE id=?').get(id);
  if (!c || c.type === 'private') throw bad('cannot add members here');
  const me = requireMember(id, ctx.userId);
  if (c.type === 'channel' && me.role === 'member') throw new HttpError(403, 'admins only');
  const uid = intParam(ctx.body.user_id);
  if (!userById(uid)) throw new HttpError(404, 'user not found');
  q('INSERT OR IGNORE INTO members(chat_id,user_id,role,joined_at) VALUES(?,?,?,?)').run(id, uid, 'member', now());
  emitChat(id, 'chat', { id });
  return { ok: true };
});

route('DELETE', '/api/chats/:id/members/:uid', (ctx) => {
  const id = intParam(ctx.params.id), uid = intParam(ctx.params.uid);
  const me = requireMember(id, ctx.userId);
  const target = memberRow(id, uid);
  if (!target) throw new HttpError(404, 'not a member');
  if (me.role === 'member' || target.role === 'owner' || (me.role === 'admin' && target.role === 'admin')) throw new HttpError(403, 'no permission');
  const before = chatMemberIds(id);
  q('DELETE FROM members WHERE chat_id=? AND user_id=?').run(id, uid);
  emitTo(before, 'chat', { id });
  return { ok: true };
});

route('PUT', '/api/chats/:id/members/:uid', (ctx) => { // set role (owner only)
  const id = intParam(ctx.params.id), uid = intParam(ctx.params.uid);
  const me = requireMember(id, ctx.userId);
  if (me.role !== 'owner') throw new HttpError(403, 'owner only');
  if (!['admin', 'member'].includes(ctx.body.role)) throw bad('role must be admin or member');
  if (!memberRow(id, uid) || uid === ctx.userId) throw bad('bad target');
  q('UPDATE members SET role=? WHERE chat_id=? AND user_id=?').run(ctx.body.role, id, uid);
  emitChat(id, 'chat', { id });
  return { ok: true };
});

route('GET', '/api/chats/:id/messages', (ctx) => {
  const id = intParam(ctx.params.id);
  requireMember(id, ctx.userId);
  const before = Number(ctx.query.get('before') || 0);
  const limit = Math.min(Math.max(Number(ctx.query.get('limit') || 50), 1), 100);
  const rows = before
    ? q('SELECT * FROM messages WHERE chat_id=? AND id<? AND deleted=0 ORDER BY id DESC LIMIT ?').all(id, before, limit)
    : q('SELECT * FROM messages WHERE chat_id=? AND deleted=0 ORDER BY id DESC LIMIT ?').all(id, limit);
  return { messages: rows.reverse().map(messageView) };
});

route('POST', '/api/chats/:id/messages', (ctx) => ({ message: createMessage(intParam(ctx.params.id), ctx.userId, ctx.body) }));

route('POST', '/api/chats/:id/read', (ctx) => {
  const id = intParam(ctx.params.id);
  requireMember(id, ctx.userId);
  const upTo = Number(ctx.body.message_id) || q('SELECT COALESCE(MAX(id),0) n FROM messages WHERE chat_id=?').get(id).n;
  q('UPDATE members SET last_read_id=MAX(last_read_id,?) WHERE chat_id=? AND user_id=?').run(upTo, id, ctx.userId);
  emitChat(id, 'read', { chat_id: id, user_id: ctx.userId, message_id: upTo });
  return { ok: true };
});

route('POST', '/api/chats/:id/typing', (ctx) => {
  const id = intParam(ctx.params.id);
  requireMember(id, ctx.userId);
  emitTo(chatMemberIds(id).filter((u) => u !== ctx.userId), 'typing', { chat_id: id, user_id: ctx.userId });
  return { ok: true };
});

route('PUT', '/api/messages/:id', (ctx) => {
  const m = getOwnMessage(intParam(ctx.params.id), ctx.userId);
  if (m.kind !== 'text' && !['photo', 'file'].includes(m.kind)) throw bad('cannot edit this message');
  const text = String(ctx.body.text || '');
  if (m.kind === 'text' && !text.trim()) throw bad('empty message');
  if (text.length > 4096) throw bad('text too long');
  q('UPDATE messages SET text=?, edited_at=? WHERE id=?').run(text, now(), m.id);
  const view = messageView(q('SELECT * FROM messages WHERE id=?').get(m.id));
  emitChat(m.chat_id, 'message_edited', view);
  return { message: view };
});

route('DELETE', '/api/messages/:id', (ctx) => {
  const m = getOwnMessage(intParam(ctx.params.id), ctx.userId, true);
  q('UPDATE messages SET deleted=1 WHERE id=?').run(m.id);
  emitChat(m.chat_id, 'message_deleted', { id: m.id, chat_id: m.chat_id });
  return { ok: true };
});

route('POST', '/api/messages/:id/forward', (ctx) => {
  const src = q('SELECT * FROM messages WHERE id=? AND deleted=0').get(intParam(ctx.params.id));
  if (!src) throw new HttpError(404, 'message not found');
  requireMember(src.chat_id, ctx.userId);
  const sender = userById(src.sender_id);
  const out = createMessage(intParam(ctx.body.chat_id), ctx.userId, {
    kind: src.kind, text: src.text, file_id: src.file_id, fwd_name: src.fwd_name || sender.display_name,
  });
  return { message: out };
});

route('POST', '/api/messages/:id/reactions', (ctx) => {
  const m = q('SELECT * FROM messages WHERE id=? AND deleted=0').get(intParam(ctx.params.id));
  if (!m) throw new HttpError(404, 'message not found');
  requireMember(m.chat_id, ctx.userId);
  const emoji = String(ctx.body.emoji || '');
  if (!emoji || [...emoji].length > 8) throw bad('bad emoji');
  const has = q('SELECT 1 FROM reactions WHERE message_id=? AND user_id=? AND emoji=?').get(m.id, ctx.userId, emoji);
  if (has) q('DELETE FROM reactions WHERE message_id=? AND user_id=? AND emoji=?').run(m.id, ctx.userId, emoji);
  else q('INSERT INTO reactions VALUES(?,?,?)').run(m.id, ctx.userId, emoji);
  const reactions = reactionsFor(m.id);
  emitChat(m.chat_id, 'reactions', { message_id: m.id, chat_id: m.chat_id, reactions });
  return { reactions };
});

route('GET', '/api/chats/:id/search', (ctx) => {
  const id = intParam(ctx.params.id);
  requireMember(id, ctx.userId);
  const s = String(ctx.query.get('q') || '');
  if (!s) return { messages: [] };
  const rows = q("SELECT * FROM messages WHERE chat_id=? AND deleted=0 AND text LIKE ? ESCAPE '\\' ORDER BY id DESC LIMIT 50").all(id, '%' + esc(s) + '%');
  return { messages: rows.map(messageView) };
});

// raw upload: POST /api/upload  headers: X-Filename, Content-Type
route('POST', '/api/upload', async (ctx, req) => {
  const len = Number(req.headers['content-length'] || 0);
  if (len > MAX_UPLOAD) throw new HttpError(413, 'file too large (max 50 MB)');
  const id = crypto.randomBytes(16).toString('hex');
  const dest = path.join(FILES_DIR, id);
  let size = 0;
  const out = fs.createWriteStream(dest);
  try {
    for await (const chunk of req) {
      size += chunk.length;
      if (size > MAX_UPLOAD) throw new HttpError(413, 'file too large (max 50 MB)');
      if (!out.write(chunk)) await new Promise((r) => out.once('drain', r));
    }
    await new Promise((r) => out.end(r));
  } catch (e) { out.destroy(); fs.rmSync(dest, { force: true }); throw e; }
  const name = decodeURIComponent(String(req.headers['x-filename'] || 'file')).replace(/[\\/\0]/g, '_').slice(0, 200);
  const mime = String(req.headers['content-type'] || 'application/octet-stream').split(';')[0].slice(0, 100);
  q('INSERT INTO files VALUES(?,?,?,?,?,?)').run(id, ctx.userId, name, mime, size, now());
  return { file: { id, name, mime, size } };
}, { raw: true });

function canReadFile(fileId, userId) {
  if (q('SELECT 1 FROM files WHERE id=? AND owner_id=?').get(fileId, userId)) return true;
  return !!q(`SELECT 1 FROM messages m JOIN members mem ON mem.chat_id=m.chat_id
              WHERE m.file_id=? AND mem.user_id=? AND m.deleted=0 LIMIT 1`).get(fileId, userId);
}

function serveFile(req, res, fileId, userId) {
  const f = q('SELECT * FROM files WHERE id=?').get(fileId);
  if (!f || !canReadFile(fileId, userId)) throw new HttpError(404, 'file not found');
  const p = path.join(FILES_DIR, f.id);
  const total = fs.statSync(p).size;
  const headers = {
    'Content-Type': f.mime || 'application/octet-stream', 'Accept-Ranges': 'bytes',
    'Content-Disposition': `inline; filename*=UTF-8''${encodeURIComponent(f.name)}`,
    'X-Content-Type-Options': 'nosniff', 'Content-Security-Policy': "sandbox; default-src 'none'",
  };
  const range = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
  if (range && (range[1] || range[2])) {
    let start = range[1] ? Number(range[1]) : Math.max(total - Number(range[2]), 0);
    let end = range[1] && range[2] ? Number(range[2]) : total - 1;
    end = Math.min(end, total - 1);
    if (start > end || start >= total) { res.writeHead(416, { 'Content-Range': `bytes */${total}` }); return res.end(); }
    res.writeHead(206, { ...headers, 'Content-Range': `bytes ${start}-${end}/${total}`, 'Content-Length': end - start + 1 });
    return fs.createReadStream(p, { start, end }).pipe(res);
  }
  res.writeHead(200, { ...headers, 'Content-Length': total });
  fs.createReadStream(p).pipe(res);
}

// ---------- web client (single file) + PWA bits ----------
const ICON = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512"><rect width="512" height="512" rx="110" fill="#2AABEE"/><path d="M120 256l272-110-60 220-90-70-50 50-12-80z" fill="#fff"/></svg>';
const STATIC = {
  '/': { type: 'text/html; charset=utf-8', body: () => fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8') },
  '/index.html': { type: 'text/html; charset=utf-8', body: () => fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8') },
  '/manifest.json': { type: 'application/manifest+json', body: JSON.stringify({
    name: 'Messenger', short_name: 'Messenger', start_url: '/', display: 'standalone',
    background_color: '#ffffff', theme_color: '#2AABEE',
    icons: [{ src: '/icon.svg', sizes: 'any', type: 'image/svg+xml', purpose: 'any maskable' }] }) },
  '/icon.svg': { type: 'image/svg+xml', body: ICON },
  '/sw.js': { type: 'text/javascript', body: "self.addEventListener('install',()=>self.skipWaiting());self.addEventListener('activate',e=>e.waitUntil(self.clients.claim()));self.addEventListener('fetch',()=>{});" },
};

// ---------- HTTP server ----------
function json(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body) });
  res.end(body);
}
async function readJson(req) {
  const chunks = []; let size = 0;
  for await (const c of req) { size += c.length; if (size > 1_000_000) throw new HttpError(413, 'body too large'); chunks.push(c); }
  if (!size) return {};
  try { const v = JSON.parse(Buffer.concat(chunks).toString('utf8')); return v && typeof v === 'object' ? v : {}; }
  catch { throw bad('invalid JSON'); }
}
function authenticate(req, url) {
  const h = req.headers.authorization || '';
  const token = h.startsWith('Bearer ') ? h.slice(7) : url.searchParams.get('token');
  if (!token) return null;
  const t = q('SELECT user_id FROM tokens WHERE token=?').get(token);
  return t ? { userId: t.user_id, token } : null;
}

// simple per-IP rate limit on auth endpoints
const attempts = new Map();
function rateLimit(ip) {
  const t = now(), a = (attempts.get(ip) || []).filter((x) => t - x < 60_000);
  a.push(t); attempts.set(ip, a);
  if (a.length > AUTH_RATE_LIMIT) throw new HttpError(429, 'too many attempts, try later');
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Headers', 'Authorization, Content-Type, X-Filename');
    res.setHeader('Access-Control-Allow-Methods', 'GET,POST,PUT,DELETE,OPTIONS');
    if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
    if (url.pathname === '/health') return json(res, 200, { ok: true });

    if (req.method === 'GET' && STATIC[url.pathname]) {
      const st = STATIC[url.pathname];
      const body = typeof st.body === 'function' ? st.body() : st.body;
      res.writeHead(200, { 'Content-Type': st.type, 'Content-Length': Buffer.byteLength(body), 'Cache-Control': 'no-cache' });
      return res.end(body);
    }

    if (req.method === 'GET' && url.pathname === '/api/events') {
      const a = authenticate(req, url);
      if (!a) throw new HttpError(401, 'unauthorized');
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
      res.write('retry: 2000\n\nevent: hello\ndata: {}\n\n');
      if (!streams.has(a.userId)) streams.set(a.userId, new Set());
      streams.get(a.userId).add(res);
      const ping = setInterval(() => res.write(': ping\n\n'), 20_000);
      req.on('close', () => { clearInterval(ping); streams.get(a.userId)?.delete(res); });
      return;
    }
    const fm = /^\/files\/([a-f0-9]{32})$/.exec(url.pathname);
    if (req.method === 'GET' && fm) {
      const a = authenticate(req, url);
      if (!a) throw new HttpError(401, 'unauthorized');
      return serveFile(req, res, fm[1], a.userId);
    }

    if (req.method === 'POST' && url.pathname === TG_PATH) {
      if (BOT_TOKEN && req.headers['x-telegram-bot-api-secret-token'] !== TG_SECRET) throw new HttpError(403, 'forbidden');
      const update = await readJson(req);
      json(res, 200, { ok: true });
      handleUpdate(update).catch((e) => console.error('bot error', e.message));
      return;
    }

    for (const r of routes) {
      if (r.method !== req.method) continue;
      const m = r.re.exec(url.pathname);
      if (!m) continue;
      const ctx = { query: url.searchParams, params: {}, body: {} };
      r.keys.forEach((k, i) => { ctx.params[k] = decodeURIComponent(m[i + 1]); });
      if (r.auth) {
        const a = authenticate(req, url);
        if (!a) throw new HttpError(401, 'unauthorized');
        Object.assign(ctx, a);
      } else if (url.pathname.startsWith('/api/auth/')) rateLimit(req.socket.remoteAddress || '?');
      if (!r.raw && req.method !== 'GET' && req.method !== 'DELETE') ctx.body = await readJson(req);
      return json(res, 200, await r.handler(ctx, req));
    }
    throw new HttpError(404, 'not found');
  } catch (e) {
    if (!(e instanceof HttpError)) console.error(e);
    if (res.headersSent) return res.end();
    json(res, e.status || 500, { error: e instanceof HttpError ? e.message : 'internal error' });
  }
});

if (require.main === module) {
  server.listen(PORT, () => {
    console.log(`Messenger server listening on :${PORT}, data in ${DATA_DIR}`);
    initBot().catch((e) => console.error('initBot failed', e.message));
  });
}
module.exports = { server, handleUpdate, outbox };
