/* Baseplate match server: crossplay matchmaking, sky drop, bots and chests.
   One process serves every device so PC, phone, Xbox and other browsers share one queue.
   Ports: 43830 loopback (this PC), 43831 HTTPS on the LAN (with the host certificate), 43832 HTTP on the LAN. */
'use strict';
const http = require('node:http'), https = require('node:https'), fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');

const LOOP_PORT = 43830, LAN_TLS_PORT = 43831, LAN_PORT = 43832;
const LAN = process.env.BASEPLATE_LAN_IP || '';
const PFX = process.env.BASEPLATE_PFX || '';
const MAX_PLAYERS = Math.max(2, Math.min(24, Number(process.env.BASEPLATE_MAX_PLAYERS) || 12));
const WAIT_SECONDS = Number(process.env.BASEPLATE_WAIT_SECONDS) || 50, FULL_SECONDS = 10;
const HALF = 160;            // baseplate is 320 x 320
const SKY_Y = 260, PLATFORM_R = 18, GLIDE_Y = 50;
const TICK = 50;             // 20 Hz simulation and snapshots
const CHEST_COUNT = 44;
const BOT_LOBBY_SECONDS = 10;  // nobody else around: quick drop with bots
const AUTO_MIN = Math.max(2, Number(process.env.BASEPLATE_AUTO_MIN) || 2); // idle auto-match players needed to start a match on their own
const AUTO_GRACE = 6000;       // a player back in the lobby gets this long before auto-match pulls them in

const WEAPONS = {
  fists:   { name: 'Fists',          dmg: 12, every: 0.45, mag: 0,  reload: 0,   spread: 0,    aimSpread: 0,    range: 2.8, pellets: 1, rarity: 'none' },
  pistol:  { name: 'Pistol',         dmg: 20, every: 0.20, mag: 12, reload: 1.2, spread: .022, aimSpread: .008, range: 90,  pellets: 1, rarity: 'common' },
  smg:     { name: 'SMG',            dmg: 13, every: 0.085,mag: 30, reload: 1.8, spread: .05,  aimSpread: .03,  range: 60,  pellets: 1, rarity: 'uncommon' },
  ar:      { name: 'Assault Rifle',  dmg: 26, every: 0.16, mag: 30, reload: 2.2, spread: .035, aimSpread: .008, range: 150, pellets: 1, rarity: 'rare' },
  shotgun: { name: 'Pump Shotgun',   dmg: 11, every: 0.90, mag: 5,  reload: 3.0, spread: .11,  aimSpread: .09,  range: 30,  pellets: 8, rarity: 'epic' },
  sniper:  { name: 'Sniper Rifle',   dmg: 105,every: 1.40, mag: 4,  reload: 2.8, spread: .06,  aimSpread: 0,    range: 400, pellets: 1, rarity: 'legendary' },
};
const LOOT = [['pistol', 30], ['smg', 25], ['ar', 22], ['shotgun', 15], ['sniper', 8]];
const ITEMS = { medkit: { name: 'Med Kit', use: 3.5, max: 3 }, potion: { name: 'Shield Potion', use: 2.2, max: 3 } };
// hotbar: 0 fists · 1-3 weapons · 4 med kits · 5 shield potions
const STORM = [ // wait (s) before shrinking, shrink time (s), radius after, damage per second outside
  { wait: 45, shrink: 35, r: 115, dps: 1 }, { wait: 35, shrink: 30, r: 70, dps: 2 }, { wait: 30, shrink: 25, r: 38, dps: 4 },
  { wait: 25, shrink: 20, r: 16, dps: 6 }, { wait: 20, shrink: 20, r: 0, dps: 10 }];
const BOT_NAMES = ['Ace', 'Bolt', 'Cinder', 'Dash', 'Echo', 'Flint', 'Gale', 'Halo', 'Iris', 'Jinx', 'Kilo', 'Lark', 'Mako', 'Nova', 'Onyx', 'Pike', 'Quill', 'Rook', 'Sable', 'Tango', 'Umber', 'Vex', 'Wren', 'Zed'];
const BOT_COLORS = ['#d9534f', '#e67e22', '#8e5bd6', '#2bb3a3', '#c2a83e', '#7d8a96', '#d65b9c', '#4e8f3a'];

/* ---------- tiny WebSocket server (RFC 6455, text frames only) ---------- */
function wsHandshake(req, socket) {
  const key = req.headers['sec-websocket-key'];
  if (!key || req.headers.upgrade?.toLowerCase() !== 'websocket') { socket.destroy(); return null; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const conn = { socket, open: true, onmessage: null, onclose: null, buf: Buffer.alloc(0), frag: [] };
  conn.send = text => {
    if (!conn.open || socket.writableLength > 1 << 20) return;
    const data = Buffer.from(text), n = data.length;
    const head = n < 126 ? Buffer.from([0x81, n]) : n < 65536 ? Buffer.from([0x81, 126, n >> 8, n & 255]) : (() => { const h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); return h; })();
    socket.write(Buffer.concat([head, data]));
  };
  conn.close = () => { if (!conn.open) return; conn.open = false; try { socket.end(Buffer.from([0x88, 0])); } catch {} conn.onclose?.(); };
  socket.on('data', chunk => {
    conn.buf = Buffer.concat([conn.buf, chunk]);
    if (conn.buf.length > 1 << 17) return conn.close();
    while (conn.buf.length >= 2) {
      const b = conn.buf, fin = b[0] & 0x80, op = b[0] & 15, masked = b[1] & 0x80;
      let len = b[1] & 127, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > 65536n) return conn.close(); len = Number(big); off = 10; }
      if (!masked) return conn.close();
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4), payload = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < len; i++) payload[i] ^= mask[i & 3];
      conn.buf = b.subarray(off + 4 + len);
      if (op === 8) return conn.close();
      if (op === 9) { socket.write(Buffer.concat([Buffer.from([0x8a, payload.length]), payload])); continue; }
      if (op === 10) continue;
      if (op === 1 || op === 0) {
        conn.frag.push(payload);
        if (fin) { const msg = Buffer.concat(conn.frag).toString('utf8'); conn.frag = []; if (msg.length <= 8192) conn.onmessage?.(msg); }
      }
    }
  });
  socket.on('close', () => { if (conn.open) { conn.open = false; conn.onclose?.(); } });
  socket.on('error', () => socket.destroy());
  return conn;
}

/* ---------- helpers ---------- */
const rand = (a, b) => a + Math.random() * (b - a);
const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
const num = (v, d = 0) => (typeof v === 'number' && Number.isFinite(v) ? v : d);
const round = v => Math.round(v * 100) / 100;
function roll() { let t = Math.random() * LOOT.reduce((s, l) => s + l[1], 0); for (const [id, w] of LOOT) { if ((t -= w) < 0) return id; } return 'pistol'; }
function cleanName(s) { s = String(s || '').replace(/[^\p{L}\p{N} _.\-]/gu, '').trim().slice(0, 16); return s || 'Player'; }
function cleanColor(s) { return /^#[0-9a-f]{6}$/i.test(String(s)) ? String(s) : '#5891b4'; }
const now = () => Date.now();

/* ---------- matches ---------- */
let nextId = 1;
const matches = new Set();

function createMatch(botLobby = false) {
  const m = { id: nextId++, phase: 'waiting', dropAt: now() + (botLobby ? BOT_LOBBY_SECONDS : WAIT_SECONDS) * 1000, actors: new Map(), chests: [], endAt: 0, winner: null, fullTriggered: false, botLobby, tickets: new Map() };
  // chests on a jittered grid so the whole baseplate has loot
  const side = Math.ceil(Math.sqrt(CHEST_COUNT)), cell = (HALF * 2 - 30) / side;
  for (let i = 0; i < side * side && m.chests.length < CHEST_COUNT; i++) {
    const gx = i % side, gz = Math.floor(i / side);
    m.chests.push({ id: m.chests.length, x: round(-HALF + 15 + cell * (gx + rand(.2, .8))), z: round(-HALF + 15 + cell * (gz + rand(.2, .8))), open: false });
  }
  matches.add(m);
  return m;
}

function humans(m) { let n = 0; for (const a of m.actors.values()) if (!a.bot) n++; return n; }
function aliveCount(m) { let n = 0; for (const a of m.actors.values()) if (a.alive) n++; return n; }

function makeActor(m, opts) {
  const ang = rand(0, Math.PI * 2), r = rand(2, PLATFORM_R - 4);
  return {
    id: nextId++, name: opts.name, color: opts.color, bot: !!opts.bot, conn: opts.conn || null,
    x: Math.cos(ang) * r, y: SKY_Y, z: Math.sin(ang) * r, yaw: rand(-Math.PI, Math.PI), pitch: 0, state: 'sky',
    hp: 100, shield: 0, items: { medkit: 0, potion: 0 }, useEnd: 0, useKind: '', alive: true, slots: [null, null, null], sel: 0, nextFire: 0, reloadEnd: 0, kills: 0, place: 0,
    lastMove: now(), firing: 0, ai: opts.bot ? { target: null, goal: null, strafe: 1, strafeAt: 0, seenAt: 0, landX: rand(-HALF + 10, HALF - 10), landZ: rand(-HALF + 10, HALF - 10), skill: rand(.75, 1.25) } : null,
  };
}

function broadcast(m, obj) { const s = JSON.stringify(obj); for (const a of m.actors.values()) if (a.conn) a.conn.send(s); }
function rosterMsg(m) { return { t: 'roster', list: [...m.actors.values()].map(a => [a.id, a.name, a.color, a.bot ? 1 : 0]) }; }

/* ---------- presence and automatic matchmaking ---------- */
const lobbies = new Set(); // lobby screens connected for presence and auto-match
function reserved(m) { const t = now(); for (const [k, until] of m.tickets) if (until < t) m.tickets.delete(k); return m.tickets.size; }
function openMatch() {
  let best = null;
  for (const m of matches) if (m.phase === 'waiting' && humans(m) + reserved(m) < MAX_PLAYERS && (!best || humans(m) > humans(best))) best = m;
  return best;
}
// players who will be pulled into a match by auto-match right now
function availableLobbies(except) { return [...lobbies].filter(c => c !== except && c.lobby.auto && !c.lobby.sentAt); }
function assignMatch(ticket) {
  for (const m of matches) if (ticket && m.tickets.has(ticket) && m.phase === 'waiting' && humans(m) < MAX_PLAYERS) { m.tickets.delete(ticket); return m; }
  const open = openMatch(); if (open) return open;
  // nobody else is around to play with: start a bot lobby that drops quickly
  return createMatch(availableLobbies().length === 0);
}
function presence() {
  let searching = 0, playing = 0;
  for (const m of matches) for (const a of m.actors.values()) if (a.conn) { if (m.phase === 'waiting') searching++; else if (a.alive || m.phase === 'live') playing++; }
  return { t: 'online', online: lobbies.size + searching + playing, lobby: lobbies.size, searching, playing, min: AUTO_MIN };
}
setInterval(() => {
  const t = now();
  for (const c of lobbies) if (c.lobby.sentAt && t - c.lobby.sentAt > 20000) c.lobby.sentAt = 0; // navigation never happened
  const idle = [...lobbies].filter(c => c.lobby.auto && !c.lobby.sentAt && t - c.lobby.since > AUTO_GRACE);
  if (idle.length) {
    // join a match that already has people waiting, or start one when enough players are online
    let m = null;
    for (const x of matches) if (x.phase === 'waiting' && humans(x) > 0 && humans(x) + reserved(x) < MAX_PLAYERS && x.dropAt - t > 4000) { m = x; break; }
    if (!m && idle.length >= AUTO_MIN) m = createMatch();
    if (m) for (const c of idle.slice(0, MAX_PLAYERS - humans(m) - reserved(m))) {
      const ticket = crypto.randomBytes(9).toString('base64url');
      m.tickets.set(ticket, t + 15000); c.lobby.sentAt = t;
      c.send(JSON.stringify({ t: 'go', ticket }));
    }
  }
  const p = JSON.stringify(presence());
  for (const c of lobbies) c.send(p);
}, 1000);

function joinQueue(conn, name, color, ticket) {
  const m = assignMatch(ticket);
  const a = makeActor(m, { name, color, conn });
  m.actors.set(a.id, a);
  conn.match = m; conn.actor = a;
  if (humans(m) >= MAX_PLAYERS && !m.fullTriggered) { m.fullTriggered = true; m.dropAt = Math.min(m.dropAt, now() + FULL_SECONDS * 1000); }
  conn.send(JSON.stringify({ t: 'match', id: m.id, you: a.id, max: MAX_PLAYERS, half: HALF, skyY: SKY_Y, platformR: PLATFORM_R, glideY: GLIDE_Y, wait: WAIT_SECONDS, full: FULL_SECONDS, chests: m.chests.map(c => [c.id, c.x, c.z, c.open ? 1 : 0]), weapons: WEAPONS, items: ITEMS, x: a.x, y: a.y, z: a.z, botLobby: m.botLobby }));
  broadcast(m, rosterMsg(m));
}

function leaveMatch(conn) {
  const m = conn.match, a = conn.actor;
  conn.match = null; conn.actor = null;
  if (!m || !a) return;
  if (m.phase === 'waiting') m.actors.delete(a.id);
  else { if (a.alive) eliminate(m, a, null, 'left'); a.conn = null; }
  if (humans(m) === 0 && m.phase === 'waiting') { matches.delete(m); return; }
  broadcast(m, rosterMsg(m));
}

function startDrop(m) {
  m.phase = 'live';
  let i = 0;
  while (m.actors.size < MAX_PLAYERS) {
    const name = BOT_NAMES[(m.id * 7 + i) % BOT_NAMES.length] + ' [BOT]';
    const b = makeActor(m, { name, color: BOT_COLORS[i % BOT_COLORS.length], bot: true });
    m.actors.set(b.id, b); i++;
  }
  for (const a of m.actors.values()) { a.state = 'dive'; a.lastMove = now(); }
  const first = STORM[0], ang = rand(0, Math.PI * 2), off = rand(0, HALF * .45);
  m.storm = { phase: 0, state: 'wait', until: now() + first.wait * 1000, cx: 0, cz: 0, r: HALF * 1.5, nx: Math.cos(ang) * off, nz: Math.sin(ang) * off, nr: first.r, tickAt: now() + 1000 };
  broadcast(m, rosterMsg(m));
  broadcast(m, { t: 'drop', bots: i });
}

function eliminate(m, victim, killer, how) {
  if (!victim.alive) return;
  victim.place = aliveCount(m);
  victim.alive = false; victim.hp = 0;
  if (killer && killer !== victim) killer.kills++;
  broadcast(m, { t: 'feed', k: killer ? killer.name : '', v: victim.name, w: killer ? weaponOf(killer) : how || '' });
  victim.conn?.send(JSON.stringify({ t: 'dead', place: victim.place, by: killer ? killer.name : '', byId: killer ? killer.id : 0, total: m.actors.size }));
  if (m.phase === 'live' && aliveCount(m) <= 1) {
    m.phase = 'ended'; m.endAt = now() + 12000;
    const w = [...m.actors.values()].find(a => a.alive);
    m.winner = w ? w.id : null;
    if (w) w.place = 1;
    broadcast(m, { t: 'end', winner: w ? w.name : '', winnerId: w ? w.id : 0 });
  }
}

function curSlot(a) { return a.sel >= 1 && a.sel <= 3 ? a.slots[a.sel - 1] : null; }
function weaponOf(a) { if (a.useEnd) return a.useKind; const s = curSlot(a); return s ? s.type : 'fists'; }
function hurt(v, dmg, ignoreShield) { const absorbed = ignoreShield ? 0 : Math.min(v.shield, dmg); v.shield -= absorbed; v.hp -= dmg - absorbed; }
function tryUse(a) {
  const kind = a.sel === 4 ? 'medkit' : a.sel === 5 ? 'potion' : '';
  if (!kind || a.useEnd || !a.items[kind] || a.state !== 'ground') return;
  if (kind === 'medkit' && a.hp >= 100 || kind === 'potion' && a.shield >= 100) return;
  a.useKind = kind; a.useStart = now(); a.useEnd = now() + ITEMS[kind].use * 1000; a.reloadEnd = 0;
}
function finishUse(a) {
  const k = a.useKind; a.useEnd = 0; a.useKind = '';
  if (!a.items[k]) return;
  a.items[k]--;
  if (k === 'medkit') a.hp = 100; else a.shield = Math.min(100, a.shield + 50);
  if (!a.items[k] && (a.sel === 4 || a.sel === 5)) a.sel = a.slots.findIndex(Boolean) + 1;
}
function stormInfo(m, t) {
  const s = m.storm; if (!s) return null;
  return { cx: round(s.cx), cz: round(s.cz), r: round(s.r), nx: round(s.nx), nz: round(s.nz), nr: round(s.nr), st: s.state, t: Math.max(0, s.until - t), p: s.phase };
}
function stormTick(m, t, dt) {
  const s = m.storm; if (!s || s.phase >= STORM.length) return;
  const P = STORM[s.phase];
  if (s.state === 'wait' && t >= s.until) { s.state = 'shrink'; s.from = { cx: s.cx, cz: s.cz, r: s.r }; s.start = t; s.until = t + P.shrink * 1000; }
  if (s.state === 'shrink') {
    const k = Math.min(1, (t - s.start) / (P.shrink * 1000));
    s.cx = s.from.cx + (s.nx - s.from.cx) * k; s.cz = s.from.cz + (s.nz - s.from.cz) * k; s.r = s.from.r + (s.nr - s.from.r) * k;
    if (k >= 1) {
      s.phase++;
      if (s.phase < STORM.length) { const N = STORM[s.phase], ang = rand(0, Math.PI * 2), off = rand(0, Math.max(0, s.r - N.r) * .8); s.nx = s.cx + Math.cos(ang) * off; s.nz = s.cz + Math.sin(ang) * off; s.nr = N.r; s.state = 'wait'; s.until = t + N.wait * 1000; }
      else s.state = 'done';
    }
  }
  if (t >= s.tickAt) {
    s.tickAt = t + 1000;
    const dps = STORM[Math.min(s.phase, STORM.length - 1)].dps;
    for (const a of m.actors.values()) {
      if (!a.alive || a.state === 'sky' || Math.hypot(a.x - s.cx, a.z - s.cz) <= s.r) continue;
      hurt(a, dps, true);
      a.conn?.send(JSON.stringify({ t: 'hurt', dmg: dps, storm: 1 }));
      if (a.hp <= 0) eliminate(m, a, null, 'storm');
    }
  }
}

/* hitscan against upright capsules (radius .6, height 2) */
function rayHit(m, shooter, ox, oy, oz, dx, dy, dz, range) {
  let best = null, bestT = range;
  for (const t of m.actors.values()) {
    if (t === shooter || !t.alive || t.state === 'sky') continue;
    const fx = ox - t.x, fz = oz - t.z, a = dx * dx + dz * dz, b = 2 * (fx * dx + fz * dz), c = fx * fx + fz * fz - .36;
    if (a < 1e-6) continue;
    const disc = b * b - 4 * a * c; if (disc < 0) continue;
    const s = Math.sqrt(disc);
    for (const tt of [(-b - s) / (2 * a), (-b + s) / (2 * a)]) {
      if (tt < 0 || tt > bestT) continue;
      const hy = oy + dy * tt - t.y;
      if (hy >= 0 && hy <= 2) { bestT = tt; best = { t, head: hy > 1.6, dist: tt }; break; }
    }
  }
  // ground
  if (dy < 0) { const tg = -oy / dy; if (tg >= 0 && tg < bestT && Math.abs(ox + dx * tg) < HALF && Math.abs(oz + dz * tg) < HALF) { bestT = tg; best = null; } }
  return { hit: best, end: [round(ox + dx * bestT), round(oy + dy * bestT), round(oz + dz * bestT)] };
}

function tryFire(m, a, dir, aiming) {
  if (!a.alive || m.phase === 'waiting' || a.state !== 'ground') return;
  if (a.sel >= 4) return tryUse(a);
  if (a.useEnd) return;
  const t = now(), type = weaponOf(a), w = WEAPONS[type], slot = curSlot(a);
  if (t < a.nextFire - 20 || t < a.reloadEnd) return;
  if (slot && slot.mag <= 0) { startReload(a); return; }
  a.nextFire = t + w.every * 1000;
  if (slot) slot.mag--;
  a.firing = t;
  let [dx, dy, dz] = dir; const len = Math.hypot(dx, dy, dz) || 1; dx /= len; dy /= len; dz /= len;
  const ox = a.x, oy = a.y + 1.5, oz = a.z, ends = [];
  const spread = aiming ? w.aimSpread : w.spread;
  for (let p = 0; p < w.pellets; p++) {
    const ex = dx + (Math.random() - .5) * 2 * spread, ey = dy + (Math.random() - .5) * 2 * spread, ez = dz + (Math.random() - .5) * 2 * spread, el = Math.hypot(ex, ey, ez);
    const r = rayHit(m, a, ox, oy, oz, ex / el, ey / el, ez / el, w.range);
    ends.push(r.end);
    if (r.hit && m.phase !== 'ended') {
      let dmg = w.dmg * (r.hit.head ? (type === 'sniper' ? 2 : 1.5) : 1);
      if (type === 'shotgun') dmg *= clamp(1.25 - r.hit.dist / w.range, .35, 1);
      const v = r.hit.t;
      if (a.bot) dmg *= v.bot ? .8 : .6; // bots go easier on people
      dmg = Math.round(dmg);
      const hadShield = v.shield > 0;
      hurt(v, dmg);
      a.conn?.send(JSON.stringify({ t: 'hit', dmg, shield: hadShield ? 1 : 0, head: r.hit.head ? 1 : 0, kill: v.hp <= 0 ? 1 : 0, x: r.end[0], y: r.end[1], z: r.end[2] }));
      v.conn?.send(JSON.stringify({ t: 'hurt', dmg, fx: round(a.x), fz: round(a.z) }));
      if (v.bot && v.ai) { v.ai.target = a.id; v.ai.seenAt = Math.min(v.ai.seenAt || t, t); }
      if (v.hp <= 0) eliminate(m, v, a);
    }
  }
  broadcast(m, { t: 'fx', by: a.id, w: type, f: [round(ox), round(oy), round(oz)], to: ends });
  if (slot && slot.mag <= 0) startReload(a);
}

function startReload(a) {
  const s = curSlot(a); if (!s || a.useEnd) return;
  const w = WEAPONS[s.type]; if (s.mag >= w.mag || now() < a.reloadEnd) return;
  a.reloadEnd = now() + w.reload * 1000; a.reloadSlot = a.sel;
}

function tryOpen(m, a) {
  if (!a.alive || a.state !== 'ground' || m.phase !== 'live') return;
  let best = null, bd = 3.2;
  for (const c of m.chests) { if (c.open) continue; const d = Math.hypot(c.x - a.x, c.z - a.z); if (d < bd) { bd = d; best = c; } }
  if (!best) return;
  best.open = true;
  const type = roll(), item = { type, mag: WEAPONS[type].mag };
  let slot = a.slots.findIndex(s => !s);
  if (slot < 0) slot = a.sel >= 1 && a.sel <= 3 ? a.sel - 1 : 0;
  a.slots[slot] = item; a.sel = slot + 1; a.reloadEnd = 0; a.useEnd = 0;
  let extra = '';
  if (Math.random() < .6) { extra = Math.random() < .5 ? 'medkit' : 'potion'; a.items[extra] = Math.min(ITEMS[extra].max, a.items[extra] + 1); }
  broadcast(m, { t: 'chest', id: best.id, by: a.id, item: type, extra });
}

/* ---------- bots ---------- */
function botThink(m, b, dt) {
  const ai = b.ai, t = now();
  if (b.state === 'dive' || b.state === 'glide') {
    const dx = ai.landX - b.x, dz = ai.landZ - b.z, d = Math.hypot(dx, dz) || 1;
    const sp = b.state === 'dive' ? 24 : 13;
    const step = Math.min(d, sp * dt);
    b.x += dx / d * step; b.z += dz / d * step; b.yaw = Math.atan2(-dx, -dz);
    b.y -= (b.state === 'dive' ? 32 : 10) * dt;
    if (b.state === 'dive' && b.y < GLIDE_Y) b.state = 'glide';
    if (b.y <= 0) { b.y = 0; b.state = 'ground'; }
    return;
  }
  if (b.useEnd) return; // busy healing
  const armed = b.slots.some(Boolean);
  if (armed && !curSlot(b)) b.sel = b.slots.findIndex(Boolean) + 1;
  // pick target: current attacker or nearest alive enemy
  let target = ai.target ? m.actors.get(ai.target) : null;
  if (!target || !target.alive || target.state !== 'ground') {
    target = null; let bd = armed ? Infinity : 22;
    for (const o of m.actors.values()) { if (o === b || !o.alive || o.state !== 'ground') continue; const d = Math.hypot(o.x - b.x, o.z - b.z); if (d < bd) { bd = d; target = o; } }
    if (target && ai.target !== target.id) { ai.target = target.id; ai.seenAt = t; }
  }
  let mx = 0, mz = 0;
  const w = WEAPONS[weaponOf(b)] || WEAPONS.fists;
  const near = target ? Math.hypot(target.x - b.x, target.z - b.z) : Infinity;
  // heal up when nobody is close
  if (near > 35 && ((b.hp < 60 && b.items.medkit) || (b.shield < 50 && b.items.potion))) {
    b.sel = b.hp < 60 && b.items.medkit ? 4 : 5; tryUse(b); if (b.useEnd) return;
  }
  // stay ahead of the storm
  const s = m.storm;
  if (s) {
    const tx = s.state === 'shrink' || s.until - t < 15000 ? s.nx : s.cx, tz = s.state === 'shrink' || s.until - t < 15000 ? s.nz : s.cz, tr = s.state === 'shrink' || s.until - t < 15000 ? s.nr : s.r;
    const d = Math.hypot(b.x - tx, b.z - tz);
    if (d > tr * .85 && d > 3 && near > 25) { mx = (tx - b.x) / d; mz = (tz - b.z) / d; }
  }
  const wantLoot = !armed || (b.slots.filter(Boolean).length < 2 && (!target || Math.hypot(target.x - b.x, target.z - b.z) > 70));
  if (wantLoot && !(mx || mz)) {
    let c = null, bd = Infinity;
    for (const ch of m.chests) { if (ch.open) continue; const d = Math.hypot(ch.x - b.x, ch.z - b.z); if (d < bd) { bd = d; c = ch; } }
    if (c && (!armed || bd < 60)) {
      if (bd < 2.6) tryOpen(m, b);
      else { mx = (c.x - b.x) / bd; mz = (c.z - b.z) / bd; }
    }
  }
  if (target && armed && !(mx || mz) || (target && !armed && Math.hypot(target.x - b.x, target.z - b.z) < 22)) {
    const dx = target.x - b.x, dz = target.z - b.z, d = Math.hypot(dx, dz) || 1;
    b.yaw = Math.atan2(-dx, -dz);
    if (t > ai.strafeAt) { ai.strafe = Math.random() < .5 ? -1 : 1; ai.strafeAt = t + rand(700, 1800); }
    const ideal = Math.min(w.range * .6, 35);
    const fwd = d > ideal ? 1 : d < ideal * .4 ? -.6 : 0;
    mx = dx / d * fwd + (-dz / d) * ai.strafe * .7; mz = dz / d * fwd + (dx / d) * ai.strafe * .7;
    const slot = curSlot(b);
    if (slot && slot.mag <= 0) startReload(b);
    else if (d <= w.range && t - ai.seenAt > (target.bot ? 650 : 1000) / ai.skill && t >= b.nextFire) {
      const err = (.03 + d * .0012) / ai.skill * (target.bot ? 1 : 1.35);
      const ty = target.y + 1.2 - (b.y + 1.5);
      const ang = Math.atan2(dz, dx) + (Math.random() - .5) * 2 * err, pitch = Math.atan2(ty, d) + (Math.random() - .5) * err;
      tryFire(m, b, [Math.cos(ang) * Math.cos(pitch), Math.sin(pitch), Math.sin(ang) * Math.cos(pitch)], d > 40);
    }
  } else if (!(mx || mz)) {
    // wander toward the middle so matches converge
    const dx = -b.x + Math.sin(t / 4000 + b.id) * 30, dz = -b.z + Math.cos(t / 4000 + b.id) * 30, d = Math.hypot(dx, dz) || 1;
    if (d > 8) { mx = dx / d; mz = dz / d; }
  }
  const ml = Math.hypot(mx, mz);
  if (ml > 0) {
    const sp = 7.5;
    b.x = clamp(b.x + mx / ml * sp * dt, -HALF + 1, HALF - 1); b.z = clamp(b.z + mz / ml * sp * dt, -HALF + 1, HALF - 1);
    if (!(target && armed)) b.yaw = Math.atan2(-mx, -mz);
  }
}

/* ---------- client messages ---------- */
function onMessage(conn, raw) {
  const t = now();
  conn.count = (conn.windowStart && t - conn.windowStart < 1000) ? conn.count + 1 : (conn.windowStart = t, 1);
  if (conn.count > 150) return;
  let msg; try { msg = JSON.parse(raw); } catch { return; }
  if (!msg || typeof msg !== 'object') return;
  if (msg.t === 'hello') { lobbies.add(conn); conn.lobby = { auto: msg.auto !== false, since: t, sentAt: 0 }; conn.send(JSON.stringify(presence())); return; }
  if (msg.t === 'auto' && conn.lobby) { conn.lobby.auto = !!msg.auto; conn.lobby.since = t; return; }
  if (msg.t === 'leaving') { lobbies.delete(conn); return; }
  if (msg.t === 'join') { lobbies.delete(conn); leaveMatch(conn); return joinQueue(conn, conn.fixedName || cleanName(msg.name), cleanColor(msg.color), typeof msg.ticket === 'string' ? msg.ticket.slice(0, 40) : ''); }
  if (msg.t === 'leave') return leaveMatch(conn);
  const m = conn.match, a = conn.actor;
  if (!m || !a || !a.alive) return;
  if (msg.t === 'm') {
    const dtm = Math.max(.02, (t - a.lastMove) / 1000); a.lastMove = t;
    let x = num(msg.x, a.x), y = num(msg.y, a.y), z = num(msg.z, a.z);
    a.yaw = num(msg.yaw, a.yaw); a.pitch = clamp(num(msg.pitch, 0), -1.5, 1.5);
    const maxStep = 30 * dtm + 1.5, dx = x - a.x, dz = z - a.z, d = Math.hypot(dx, dz);
    let corrected = false;
    if (d > maxStep) { x = a.x + dx / d * maxStep; z = a.z + dz / d * maxStep; corrected = d > maxStep + 3; }
    if (a.state === 'sky') {
      const r = Math.hypot(x, z); if (r > PLATFORM_R) { x *= PLATFORM_R / r; z *= PLATFORM_R / r; }
      y = clamp(y, SKY_Y, SKY_Y + 4);
    } else {
      x = clamp(x, -HALF + .5, HALF - .5); z = clamp(z, -HALF + .5, HALF - .5);
      if (a.state === 'dive' || a.state === 'glide') {
        y = Math.min(y, a.y + .5);
        const st = msg.st === 'glide' || msg.st === 'ground' ? msg.st : 'dive';
        if (y <= .05) { y = 0; a.state = 'ground'; } else if (st === 'glide' || y < GLIDE_Y) a.state = 'glide';
      } else y = clamp(y, 0, 3.5);
    }
    a.x = x; a.y = Math.max(0, y); a.z = z;
    if (corrected) conn.send(JSON.stringify({ t: 'pos', x: round(a.x), y: round(a.y), z: round(a.z) }));
    return;
  }
  if (msg.t === 'fire' && Array.isArray(msg.d) && msg.d.length === 3) return tryFire(m, a, msg.d.map(v => num(v, 0)), !!msg.aim);
  if (msg.t === 'open') return tryOpen(m, a);
  if (msg.t === 'reload') return startReload(a);
  if (msg.t === 'sel' && Number.isInteger(msg.i) && msg.i >= 0 && msg.i <= 5) { if (a.sel !== msg.i) { a.sel = msg.i; a.reloadEnd = 0; a.useEnd = 0; a.useKind = ''; } return; }
}

/* ---------- simulation loop ---------- */
setInterval(() => {
  const t = now(), dt = TICK / 1000;
  for (const m of matches) {
    if (m.phase === 'waiting' && t >= m.dropAt) startDrop(m);
    if (m.phase === 'live') stormTick(m, t, dt);
    if (m.phase === 'ended' && t >= m.endAt) { broadcast(m, { t: 'closed' }); for (const a of m.actors.values()) if (a.conn) { a.conn.match = null; a.conn.actor = null; } matches.delete(m); continue; }
    for (const a of m.actors.values()) {
      if (!a.alive) continue;
      if (a.reloadEnd && t >= a.reloadEnd) { const s = a.slots[(a.reloadSlot ?? a.sel) - 1]; if (s) s.mag = WEAPONS[s.type].mag; a.reloadEnd = 0; }
      if (a.useEnd && t >= a.useEnd) finishUse(a);
      if (a.bot) botThink(m, a, dt);
      else if ((a.state === 'dive' || a.state === 'glide') && t - a.lastMove > 1000) {
        // keep falling if a device stops sending (tab hidden, lost focus)
        a.y = Math.max(0, a.y - (a.state === 'dive' ? 32 : 10) * dt);
        if (a.state === 'dive' && a.y < GLIDE_Y) a.state = 'glide';
        if (a.y <= 0) a.state = 'ground';
      }
    }
    if (!(m.phase === 'waiting' && reserved(m) > 0) && (!m.actors.size || ![...m.actors.values()].some(a => a.conn))) { matches.delete(m); continue; }
    const actors = [], alive = aliveCount(m);
    for (const a of m.actors.values()) actors.push([a.id, round(a.x), round(a.y), round(a.z), round(a.yaw), a.state, a.alive ? 1 : 0, weaponOf(a), t - a.firing < 200 ? 1 : 0]);
    const base = { t: 's', storm: stormInfo(m, t), ph: m.phase, bl: m.botLobby ? 1 : 0, cd: Math.max(0, m.dropAt - t), al: alive, hn: humans(m), n: m.actors.size, a: actors };
    for (const a of m.actors.values()) {
      if (!a.conn) continue;
      base.me = { hp: Math.max(0, Math.round(a.hp)), sh: Math.round(a.shield), sl: a.slots.map(s => s && [s.type, s.mag]), it: [a.items.medkit, a.items.potion], sel: a.sel, rl: a.reloadEnd ? Math.max(0, a.reloadEnd - t) : 0, use: a.useEnd ? [a.useEnd - t, ITEMS[a.useKind].use * 1000] : 0, k: a.kills, st: a.state };
      a.conn.send(JSON.stringify(base));
    }
  }
}, TICK);

/* ---------- HTTP ---------- */
/* Accept a WebSocket for matchmaking (used by the online server too). */
function acceptSocket(req, socket, opts = {}) {
  const conn = wsHandshake(req, socket); if (!conn) return null;
  if (opts.name) conn.fixedName = cleanName(opts.name);
  conn.onmessage = raw => onMessage(conn, raw);
  conn.onclose = () => { lobbies.delete(conn); leaveMatch(conn); };
  return conn;
}
if (require.main === module) {
const gameHtml = () => fs.readFileSync(path.join(__dirname, 'public/game.html'));
const threeJs = fs.readFileSync(path.join(__dirname, 'public/vendor/three.min.js'));
const hosts = new Set(['127.0.0.1:' + LOOP_PORT, 'localhost:' + LOOP_PORT]);
const origins = new Set(['http://127.0.0.1:' + LOOP_PORT, 'http://localhost:' + LOOP_PORT, 'http://127.0.0.1:43827', 'http://localhost:43827']); // game pages + desktop lobby
if (LAN) { hosts.add(LAN + ':' + LAN_PORT); origins.add('http://' + LAN + ':' + LAN_PORT); origins.add('https://' + LAN + ':43828'); origins.add('http://' + LAN + ':43829'); if (PFX) { hosts.add(LAN + ':' + LAN_TLS_PORT); origins.add('https://' + LAN + ':' + LAN_TLS_PORT); } }

function handle(req, res) {
  res.setHeader('X-Content-Type-Options', 'nosniff'); res.setHeader('Referrer-Policy', 'no-referrer'); res.setHeader('X-Frame-Options', 'DENY');
  if (!hosts.has(req.headers.host) || req.method !== 'GET') { res.writeHead(403); return res.end(); }
  const route = new URL(req.url, 'http://x').pathname;
  if (route === '/health') { res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ app: 'BaseplateMatch', matches: matches.size })); }
  if (route === '/') { res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' }); return res.end(gameHtml()); }
  if (route === '/three.min.js') { res.writeHead(200, { 'Content-Type': 'text/javascript; charset=utf-8', 'Cache-Control': 'max-age=86400' }); return res.end(threeJs); }
  res.writeHead(404); res.end();
}
function upgrade(req, socket) {
  if (!hosts.has(req.headers.host) || !origins.has(req.headers.origin) || new URL(req.url, 'http://x').pathname !== '/ws') { socket.destroy(); return; }
  acceptSocket(req, socket);
}
function listen(server, port, bind, label) {
  server.on('upgrade', upgrade);
  server.on('error', async e => {
    if (e.code === 'EADDRINUSE' && bind === '127.0.0.1') {
      try { const r = await (await fetch('http://127.0.0.1:' + port + '/health', { signal: AbortSignal.timeout(1500) })).json(); if (r.app === 'BaseplateMatch') { process.exit(0); } } catch {}
    }
    console.error('Match server could not open ' + label + ': ' + e.message);
  });
  server.listen(port, bind, () => console.log(label + ': ' + (server instanceof https.Server ? 'https' : 'http') + '://' + bind + ':' + port));
}
listen(http.createServer(handle), LOOP_PORT, '127.0.0.1', 'Match (this PC)');
if (LAN) {
  if (PFX) { try { listen(https.createServer({ pfx: fs.readFileSync(PFX), passphrase: process.env.BASEPLATE_PFX_KEY }, handle), LAN_TLS_PORT, LAN, 'Match (devices, secure)'); } catch (e) { console.error('Secure match port unavailable: ' + e.message); } }
  listen(http.createServer(handle), LAN_PORT, LAN, 'Match (devices, guest)');
}
}
module.exports = { matches, MAX_PLAYERS, acceptSocket, presence };
