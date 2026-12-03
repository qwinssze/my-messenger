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

// ---------- helpers ----------
const now = () => Date.now();
const q = (sql) => db.prepare(sql);
class HttpError extends Error { constructor(status, msg) { super(msg); this.status = status; } }
const bad = (m) => new HttpError(400, m);

function hashPassword(pw, salt) { return crypto.scryptSync(pw, salt, 32).toString('hex'); }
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

// ---------- routing ----------
const routes = [];
function route(method, pattern, handler, { auth = true, raw = false } = {}) {
  const keys = [];
  const re = new RegExp('^' + pattern.replace(/:(\w+)/g, (_, k) => { keys.push(k); return '([^/]+)'; }) + '$');
  routes.push({ method, re, keys, handler, auth, raw });
}
const esc = (s) => String(s).replace(/[\\%_]/g, (c) => '\\' + c);
const intParam = (v) => { const n = Number(v); if (!Number.isInteger(n) || n <= 0) throw bad('bad id'); return n; };

route('POST', '/api/register', (ctx) => {
  const { username, password, display_name } = ctx.body;
  if (!/^[a-zA-Z][a-zA-Z0-9_]{2,31}$/.test(username || '')) throw bad('username: 3-32 chars, letters/digits/_, starts with a letter');
  if (typeof password !== 'string' || password.length < 6) throw bad('password must be at least 6 chars');
  const name = String(display_name || username).trim().slice(0, 64);
  if (!name) throw bad('display_name required');
  if (q('SELECT 1 FROM users WHERE username=?').get(username)) throw new HttpError(409, 'username taken');
  const salt = crypto.randomBytes(16).toString('hex');
  const info = q('INSERT INTO users(username,display_name,salt,pass_hash,created_at) VALUES(?,?,?,?,?)')
    .run(username, name, salt, hashPassword(password, salt), now());
  const uid = Number(info.lastInsertRowid);
  makeChat('private', null, uid, []); // "Saved Messages"
  const token = newToken();
  q('INSERT INTO tokens VALUES(?,?,?)').run(token, uid, now());
  return { token, user: publicUser(userById(uid)) };
}, { auth: false });

route('POST', '/api/login', (ctx) => {
  const u = q('SELECT * FROM users WHERE username=?').get(String(ctx.body.username || ''));
  const ok = u && crypto.timingSafeEqual(Buffer.from(hashPassword(String(ctx.body.password || ''), u.salt), 'hex'), Buffer.from(u.pass_hash, 'hex'));
  if (!ok) throw new HttpError(401, 'wrong username or password');
  const token = newToken();
  q('INSERT INTO tokens VALUES(?,?,?)').run(token, u.id, now());
  return { token, user: publicUser(u) };
}, { auth: false });

route('POST', '/api/logout', (ctx) => { q('DELETE FROM tokens WHERE token=?').run(ctx.token); return { ok: true }; });
route('GET', '/api/me', (ctx) => ({ user: publicUser(userById(ctx.userId)) }));
route('PUT', '/api/me', (ctx) => {
  const { display_name, bio } = ctx.body;
  if (display_name !== undefined) {
    const n = String(display_name).trim().slice(0, 64);
    if (!n) throw bad('display_name empty');
    q('UPDATE users SET display_name=? WHERE id=?').run(n, ctx.userId);
  }
  if (bio !== undefined) q('UPDATE users SET bio=? WHERE id=?').run(String(bio).slice(0, 200), ctx.userId);
  return { user: publicUser(userById(ctx.userId)) };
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
  if (a.length > 20) throw new HttpError(429, 'too many attempts, try later');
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
      } else rateLimit(req.socket.remoteAddress || '?');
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
  server.listen(PORT, () => console.log(`Messenger server listening on :${PORT}, data in ${DATA_DIR}`));
}
module.exports = { server };
