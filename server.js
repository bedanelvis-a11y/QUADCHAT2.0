'use strict';
// QuadChat server - no dependencies, just Node.js 16+.  Run:  node server.js

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const MAX_PER_ROOM = 4;                 // max people per code
const GRACE_MS = 20 * 1000;             // closed tab / page reload grace before leaving the room
const SESSION_MS = 12 * 60 * 60 * 1000; // stay logged in for 12h at most
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no 0/O/1/I to avoid mix-ups
const USERS_FILE = process.env.USERS_FILE || path.join(__dirname, 'users.json');

// photos and voice notes (kept in memory only, erased when the room closes)
const MAX_IMAGE_BYTES = 6 * 1024 * 1024;        // biggest photo accepted
const MAX_AUDIO_BYTES = 4 * 1024 * 1024;        // biggest voice note accepted (voice-changed notes are WAV, so a bit larger)
const MAX_VOICE_SECONDS = 180;
const MAX_ROOM_MEDIA_BYTES = 40 * 1024 * 1024;  // per room; the oldest files are dropped past this

// reactions and deleting
const REACTIONS = ['👍', '❤️', '😂', '😮', '😢', '🙏'];   // the only emoji that can be used
const MAX_TRACKED_MSGS = 300;                            // per room; older messages can no longer be reacted to or deleted

// ---------------------------------------------------------------- accounts
let users = {};
try { users = JSON.parse(fs.readFileSync(USERS_FILE, 'utf8')); } catch (_) { /* first run */ }
const saveUsers = () => fs.writeFileSync(USERS_FILE, JSON.stringify(users, null, 2));

function hashPassword(pw) {
  const salt = crypto.randomBytes(16).toString('hex');
  return { salt, hash: crypto.scryptSync(pw, salt, 64).toString('hex') };
}
function checkPassword(pw, rec) {
  const a = crypto.scryptSync(pw, rec.salt, 64);
  const b = Buffer.from(rec.hash, 'hex');
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

// ------------------------------------------------------- sessions and rooms
const sessions = new Map();   // token -> session
const byUser = new Map();     // lowercase username -> token (one login per user)
const rooms = new Map();      // code -> { code, members: [session] }   (memory only)
const media = new Map();      // id -> { room: code, type, buf }         (memory only)

function newCode() {
  let code;
  do {
    code = '';
    for (let i = 0; i < 6; i++) code += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)];
  } while (rooms.has(code));
  return code;
}

function roomState(room) {
  return { code: room.code, max: MAX_PER_ROOM, members: room.members.map(m => m.username), owner: room.owner.username, locked: room.locked };
}

function send(s, event, data) {
  const chunk = 'event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n';
  for (const res of s.streams) res.write(chunk);
}
function broadcast(room, event, data) {
  for (const m of room.members) send(m, event, data);
}

function createRoom(s) {
  const room = { code: newCode(), members: [s], owner: s, locked: false, banned: new Set(), mediaIds: [], mediaBytes: 0, msgs: new Map() };
  rooms.set(room.code, room);
  s.room = room;
  return room;
}

function purgeMedia(room) {
  for (const id of room.mediaIds) media.delete(id);
  room.mediaIds = [];
  room.mediaBytes = 0;
}

function trackMsg(room, id, from, mediaId) {
  room.msgs.set(id, { from, mediaId: mediaId || null, rx: new Map() });   // rx: emoji -> Set of usernames
  while (room.msgs.size > MAX_TRACKED_MSGS) room.msgs.delete(room.msgs.keys().next().value);
}
function reactionsOf(m) {
  const out = {};
  for (const [emoji, who] of m.rx) if (who.size) out[emoji] = [...who];
  return out;
}

function closeRoom(room, owner) {
  rooms.delete(room.code);              // the owner left -> the code is erased for everyone
  purgeMedia(room);                     // ...and so are its photos and voice notes
  const others = room.members.filter(m => m !== owner);
  room.members = [];
  for (const m of others) {
    m.room = null;
    const fresh = createRoom(m);        // everyone else gets a brand-new room of their own
    send(m, 'state', roomState(fresh));
    send(m, 'system', { text: owner.username + ' closed the room by leaving. You now have a new code.' });
  }
}

function leaveRoom(s) {
  const room = s.room;
  if (!room) return;
  s.room = null;
  if (room.owner === s) return closeRoom(room, s);   // owner leaves -> room closes
  room.members = room.members.filter(m => m !== s);
  broadcast(room, 'state', roomState(room));
  broadcast(room, 'system', { text: s.username + ' left the room' });
}

function joinRoom(s, room) {
  room.members.push(s);
  s.room = room;
  broadcast(room, 'state', roomState(room));
  broadcast(room, 'system', { text: s.username + ' joined the room' });
}

function createSession(username) {
  const key = username.toLowerCase();
  const old = byUser.get(key);
  if (old && sessions.has(old)) destroySession(sessions.get(old));
  const s = {
    token: crypto.randomBytes(24).toString('hex'),
    username,
    streams: new Set(),
    room: null,
    timer: null,
    expires: Date.now() + SESSION_MS,
    lastMsg: 0,
    lastTyping: 0,
    lastMedia: 0,
    lastReact: 0,
    fails: [],
  };
  sessions.set(s.token, s);
  byUser.set(key, s.token);
  createRoom(s);                        // every login gets a brand-new code
  return s;
}

function destroySession(s) {
  clearTimeout(s.timer);
  leaveRoom(s);                         // logging out erases your code if you were alone in it
  for (const res of s.streams) res.end();
  s.streams.clear();
  sessions.delete(s.token);
  if (byUser.get(s.username.toLowerCase()) === s.token) byUser.delete(s.username.toLowerCase());
}

// ------------------------------------------------------------------ helpers
function getSession(req, url) {
  const h = req.headers.authorization || '';
  const token = h.startsWith('Bearer ') ? h.slice(7) : url.searchParams.get('token'); // SSE can't set headers
  const s = token && sessions.get(token);
  if (!s) return null;
  if (s.expires < Date.now()) { destroySession(s); return null; }
  return s;
}

function json(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(obj));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    if (!(req.headers['content-type'] || '').startsWith('application/json')) return reject(new Error('bad type'));
    let data = '';
    req.on('data', c => { data += c; if (data.length > 10000) { reject(new Error('too big')); req.destroy(); } });
    req.on('end', () => { try { resolve(data ? JSON.parse(data) : {}); } catch (e) { reject(e); } });
    req.on('error', reject);
  });
}

function readRaw(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', c => {
      size += c.length;
      if (size > limit) { reject(new Error('too big')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

// Decide what an uploaded file really is from its first bytes (never trust the browser's label).
// SVG and anything else that could carry scripts is deliberately not accepted.
function sniffMedia(b) {
  if (b.length < 12) return null;
  const head = b.toString('latin1', 0, 12);
  if (b[0] === 0x89 && head.slice(1, 4) === 'PNG') return { kind: 'image', type: 'image/png' };
  if (b[0] === 0xFF && b[1] === 0xD8 && b[2] === 0xFF) return { kind: 'image', type: 'image/jpeg' };
  if (head.startsWith('GIF87a') || head.startsWith('GIF89a')) return { kind: 'image', type: 'image/gif' };
  if (head.startsWith('RIFF') && head.slice(8, 12) === 'WEBP') return { kind: 'image', type: 'image/webp' };
  if (b[0] === 0x1A && b[1] === 0x45 && b[2] === 0xDF && b[3] === 0xA3) return { kind: 'audio', type: 'audio/webm' }; // Chrome, Firefox, Edge
  if (head.startsWith('RIFF') && head.slice(8, 12) === 'WAVE') return { kind: 'audio', type: 'audio/wav' };       // voice-changed notes
  if (head.startsWith('OggS')) return { kind: 'audio', type: 'audio/ogg' };
  if (head.slice(4, 8) === 'ftyp') return { kind: 'audio', type: 'audio/mp4' };                                    // Safari
  return null;
}

const loginAttempts = new Map(); // ip -> [timestamps]
function tooManyAttempts(ip) {
  const now = Date.now();
  const list = (loginAttempts.get(ip) || []).filter(t => now - t < 5 * 60 * 1000);
  loginAttempts.set(ip, list);
  return list.length >= 15;
}

// ------------------------------------------------------------------- server
const server = http.createServer(async (req, res) => {
  // CORS: lets the page work even if it was opened as a file or from VS Code Live Server
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }

  const url = new URL(req.url, 'http://localhost');
  const route = req.method + ' ' + url.pathname;
  const ip = req.socket.remoteAddress;

  try {
    // ---- the web page
    if (route === 'GET /' || route === 'GET /index.html') {
      return fs.readFile(path.join(__dirname, 'index.html'), (err, html) => {
        if (err) return json(res, 500, { error: 'index.html not found next to server.js' });
        res.writeHead(200, {
          'Content-Type': 'text/html; charset=utf-8',
          'X-Content-Type-Options': 'nosniff',
          'Content-Security-Policy': "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src 'self' blob:; media-src 'self'",
        });
        res.end(html);
      });
    }

    // ---- lets the page check that this really is the QuadChat server
    if (route === 'GET /api/ping') return json(res, 200, { app: 'quadchat' });

    // ---- register / login
    if (route === 'POST /api/register' || route === 'POST /api/login') {
      const body = await readBody(req);
      const username = String(body.username || '').trim();
      const password = String(body.password || '');
      if (tooManyAttempts(ip)) return json(res, 429, { error: 'Too many attempts. Wait a few minutes.' });
      loginAttempts.get(ip).push(Date.now());
      const key = username.toLowerCase();

      if (url.pathname === '/api/register') {
        if (!/^[A-Za-z0-9_]{3,20}$/.test(username)) return json(res, 400, { error: 'Username: 3-20 letters, numbers or _' });
        if (password.length < 6 || password.length > 100) return json(res, 400, { error: 'Password must be at least 6 characters' });
        if (users[key]) return json(res, 409, { error: 'That username is taken' });
        users[key] = Object.assign({ name: username }, hashPassword(password));
        saveUsers();
      } else {
        const rec = users[key];
        if (!rec || !checkPassword(password, rec)) return json(res, 401, { error: 'Wrong username or password' });
      }
      const s = createSession(users[key].name);
      return json(res, 200, { username: s.username, token: s.token });
    }

    // ---- everything below needs a login
    const s = getSession(req, url);
    if (!s) return json(res, 401, { error: 'Please log in' });

    if (route === 'GET /api/me') return json(res, 200, { username: s.username });

    if (route === 'POST /api/logout') {
      destroySession(s);
      return json(res, 200, { ok: true });
    }

    // ---- live updates (Server-Sent Events)
    if (route === 'GET /api/events') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache, no-transform',
        Connection: 'keep-alive',
        'X-Accel-Buffering': 'no',
      });
      res.write(': connected\n\n');
      clearTimeout(s.timer);
      s.streams.add(res);
      if (!s.room) createRoom(s);       // came back after the grace period -> fresh code
      send(s, 'state', roomState(s.room));
      req.on('close', () => {
        s.streams.delete(res);
        if (s.streams.size === 0 && sessions.get(s.token) === s) {
          s.timer = setTimeout(() => leaveRoom(s), GRACE_MS); // tab closed -> leave soon
        }
      });
      return;
    }

    // ---- join someone else's code
    if (route === 'POST /api/join') {
      const body = await readBody(req);
      const now = Date.now();
      s.fails = s.fails.filter(t => now - t < 60 * 1000);
      if (s.fails.length >= 10) return json(res, 429, { error: 'Too many wrong codes. Wait a minute.' });
      const code = String(body.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
      const room = rooms.get(code);
      if (!room) { s.fails.push(now); return json(res, 404, { error: 'No room with that code' }); }
      if (room === s.room) return json(res, 400, { error: 'You are already in this room' });
      if (room.banned.has(s.username.toLowerCase())) return json(res, 403, { error: 'You were removed from that room' });
      if (room.locked) return json(res, 403, { error: 'That room is locked by its owner' });
      if (room.members.length >= MAX_PER_ROOM) return json(res, 409, { error: 'That room is full (' + MAX_PER_ROOM + '/' + MAX_PER_ROOM + ')' });
      leaveRoom(s);                     // your old code is erased if you were alone
      joinRoom(s, room);
      return json(res, 200, { ok: true });
    }

    // ---- leave and get a brand-new code
    if (route === 'POST /api/newroom') {
      leaveRoom(s);
      const room = createRoom(s);
      send(s, 'state', roomState(room));
      send(s, 'system', { text: 'New room created. Share the code to invite people.' });
      return json(res, 200, { ok: true });
    }

    // ---- typing indicator (tell the others in the room, not yourself)
    if (route === 'POST /api/typing') {
      if (!s.room) return json(res, 200, { ok: true });
      const now = Date.now();
      if (now - (s.lastTyping || 0) >= 1000) {          // at most one signal per second
        s.lastTyping = now;
        for (const m of s.room.members) if (m !== s) send(m, 'typing', { from: s.username });
      }
      return json(res, 200, { ok: true });
    }

    // ---- send a chat message
    if (route === 'POST /api/send') {
      const body = await readBody(req);
      const text = String(body.text || '').trim().slice(0, 500);
      if (!text) return json(res, 400, { error: 'Empty message' });
      const now = Date.now();
      if (now - s.lastMsg < 250) return json(res, 429, { error: 'Slow down a little' });
      s.lastMsg = now;
      if (!s.room) return json(res, 400, { error: 'You are not in a room' });
      const id = crypto.randomBytes(6).toString('hex');
      trackMsg(s.room, id, s.username, null);
      broadcast(s.room, 'message', { id, from: s.username, text, ts: now });
      return json(res, 200, { ok: true });
    }

    // ---- send a photo or a voice note (the request body is the raw file)
    if (route === 'POST /api/media') {
      const room = s.room;
      if (!room) { req.resume(); return json(res, 400, { error: 'You are not in a room' }); }
      const now = Date.now();
      if (now - s.lastMedia < 1000) { req.resume(); return json(res, 429, { error: 'Slow down a little' }); }
      s.lastMedia = now;
      const declared = parseInt(req.headers['content-length'] || '0', 10);
      if (declared > MAX_IMAGE_BYTES) {
        res.setHeader('Connection', 'close');
        return json(res, 413, { error: 'That file is too big (photos up to 6 MB, voice notes up to 4 MB)' });
      }
      const buf = await readRaw(req, MAX_IMAGE_BYTES);
      if (s.room !== room) return json(res, 409, { error: 'You left the room before the upload finished' });
      const kind = sniffMedia(buf);
      if (!kind) return json(res, 415, { error: 'Only PNG, JPEG, GIF or WebP photos and voice notes are allowed' });
      if (kind.kind === 'audio' && buf.length > MAX_AUDIO_BYTES) return json(res, 413, { error: 'That voice note is too big (4 MB max)' });

      const id = crypto.randomBytes(16).toString('hex');
      media.set(id, { room: room.code, type: kind.type, buf });
      room.mediaIds.push(id);
      room.mediaBytes += buf.length;
      while (room.mediaBytes > MAX_ROOM_MEDIA_BYTES && room.mediaIds.length > 1) {   // drop the oldest files
        const oldId = room.mediaIds.shift();
        const old = media.get(oldId);
        if (old) room.mediaBytes -= old.buf.length;
        media.delete(oldId);
      }

      const out = { id, kind: kind.kind };
      if (kind.kind === 'audio') {
        out.dur = Math.min(MAX_VOICE_SECONDS, Math.max(1, parseInt(url.searchParams.get('dur'), 10) || 1));
      }
      const caption = kind.kind === 'image' ? String(url.searchParams.get('caption') || '').trim().slice(0, 500) : '';
      const msgId = crypto.randomBytes(6).toString('hex');
      trackMsg(room, msgId, s.username, id);
      broadcast(room, 'message', { id: msgId, from: s.username, text: caption, ts: now, media: out });
      return json(res, 200, { ok: true });
    }

    // ---- download a photo or voice note (only people currently in the same room)
    const mm = req.method === 'GET' && url.pathname.match(/^\/api\/media\/([a-f0-9]{32})$/);
    if (mm) {
      const item = media.get(mm[1]);
      if (!item || !s.room || s.room.code !== item.room) return json(res, 404, { error: 'Not found' });
      const total = item.buf.length;
      const headers = {
        'Content-Type': item.type,
        'Accept-Ranges': 'bytes',                       // Safari needs this to play audio
        'Cache-Control': 'private, max-age=3600',
        'X-Content-Type-Options': 'nosniff',
        'Content-Security-Policy': "default-src 'none'; sandbox",
        'Content-Disposition': 'inline',
      };
      const range = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
      if (range && (range[1] !== '' || range[2] !== '')) {
        let start, end;
        if (range[1] === '') {                          // "last N bytes"
          start = Math.max(0, total - parseInt(range[2], 10));
          end = total - 1;
        } else {
          start = parseInt(range[1], 10);
          end = range[2] === '' ? total - 1 : Math.min(parseInt(range[2], 10), total - 1);
        }
        if (start > end || start >= total) {
          res.writeHead(416, { 'Content-Range': 'bytes */' + total });
          return res.end();
        }
        res.writeHead(206, Object.assign({}, headers, {
          'Content-Range': 'bytes ' + start + '-' + end + '/' + total,
          'Content-Length': end - start + 1,
        }));
        return res.end(item.buf.subarray(start, end + 1));
      }
      res.writeHead(200, Object.assign({}, headers, { 'Content-Length': total }));
      return res.end(item.buf);
    }

    // ---- react to a message (tap the same emoji again to take it back)
    if (route === 'POST /api/react') {
      const body = await readBody(req);
      const room = s.room;
      if (!room) return json(res, 400, { error: 'You are not in a room' });
      const now = Date.now();
      if (now - s.lastReact < 150) return json(res, 429, { error: 'Slow down a little' });
      s.lastReact = now;
      const emoji = String(body.emoji || '');
      if (!REACTIONS.includes(emoji)) return json(res, 400, { error: 'That reaction is not allowed' });
      const id = String(body.id || '');
      const m = room.msgs.get(id);
      if (!m) return json(res, 404, { error: 'That message is gone' });
      let who = m.rx.get(emoji);
      if (!who) { who = new Set(); m.rx.set(emoji, who); }
      if (who.has(s.username)) who.delete(s.username); else who.add(s.username);
      broadcast(room, 'reactions', { id, reactions: reactionsOf(m) });
      return json(res, 200, { ok: true });
    }

    // ---- delete a message for everyone (its author, or the room owner)
    if (route === 'POST /api/delete') {
      const body = await readBody(req);
      const room = s.room;
      if (!room) return json(res, 400, { error: 'You are not in a room' });
      const id = String(body.id || '');
      const m = room.msgs.get(id);
      if (!m) return json(res, 404, { error: 'That message is gone' });
      if (m.from !== s.username && room.owner !== s) return json(res, 403, { error: 'You can only delete your own messages' });
      room.msgs.delete(id);
      if (m.mediaId) {                                  // free the photo or voice note too
        const item = media.get(m.mediaId);
        if (item) room.mediaBytes -= item.buf.length;
        media.delete(m.mediaId);
        room.mediaIds = room.mediaIds.filter(x => x !== m.mediaId);
      }
      broadcast(room, 'deleted', { id });
      return json(res, 200, { ok: true });
    }

    // ---- typing indicator (tells the others in the room, not you)
    if (route === 'POST /api/typing') {
      const now = Date.now();
      if (s.room && now - s.lastTyping >= 1000) {
        s.lastTyping = now;
        for (const m of s.room.members) if (m !== s) send(m, 'typing', { from: s.username });
      }
      return json(res, 200, { ok: true });
    }

    // ---- room owner: lock or unlock the room
    if (route === 'POST /api/lock') {
      const room = s.room;
      if (!room || room.owner !== s) return json(res, 403, { error: 'Only the room owner can do that' });
      const body = await readBody(req);
      room.locked = !!body.locked;
      broadcast(room, 'state', roomState(room));
      broadcast(room, 'system', { text: s.username + (room.locked ? ' locked the room. No one new can join.' : ' unlocked the room.') });
      return json(res, 200, { ok: true });
    }

    // ---- room owner: remove someone (they get a new code and cannot rejoin this room)
    if (route === 'POST /api/kick') {
      const room = s.room;
      if (!room || room.owner !== s) return json(res, 403, { error: 'Only the room owner can do that' });
      const body = await readBody(req);
      const name = String(body.username || '').toLowerCase();
      const target = room.members.find(m => m.username.toLowerCase() === name);
      if (!target) return json(res, 404, { error: 'That person is not in the room' });
      if (target === s) return json(res, 400, { error: "You can't remove yourself. Use New code to leave." });
      room.members = room.members.filter(m => m !== target);
      room.banned.add(name);
      target.room = null;
      broadcast(room, 'state', roomState(room));
      broadcast(room, 'system', { text: target.username + ' was removed from the room' });
      const fresh = createRoom(target);
      send(target, 'state', roomState(fresh));
      send(target, 'system', { text: 'The room owner removed you. You now have a new code.' });
      return json(res, 200, { ok: true });
    }

    json(res, 404, { error: 'Not found' });
  } catch (e) {
    if (!res.headersSent) json(res, 400, { error: 'Bad request' });
  }
});

// keep SSE connections alive and clean up old sessions
setInterval(() => {
  for (const s of sessions.values()) {
    if (s.expires < Date.now()) destroySession(s);
    else for (const res of s.streams) res.write(': ping\n\n');
  }
}, 25 * 1000);

server.on('error', err => {
  if (err.code === 'EADDRINUSE') {
    console.log('Port ' + PORT + ' is already in use (maybe QuadChat is already running in another terminal).');
    console.log('Close that one, or use another port:');
    console.log('  Windows PowerShell:  $env:PORT=3001; node server.js');
    console.log('  Mac / Linux:         PORT=3001 node server.js');
  } else {
    console.log(err);
  }
  process.exit(1);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('QuadChat running:  http://localhost:' + PORT);
  console.log('Friends on your Wi-Fi can use:  http://<your-PC-IP>:' + PORT);
  console.log('Open that address in your browser (not the .html file).');
});
