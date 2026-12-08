/* Baseplate online server: one public web address for every device.
   Hosts the lobby, the game and matchmaking. Accounts use Firebase (Auth + Firestore) when configured;
   without Firebase it still runs with guest play.
   Environment:
     PORT                      set by the host (Render)
     SESSION_SECRET            long random string (Render generates it)
     FIREBASE_WEB_CONFIG       the web app config JSON from the Firebase console
     FIREBASE_SERVICE_ACCOUNT  the service-account key JSON (keep secret) */
'use strict';
const http = require('node:http'), fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const match = require('./match.cjs');

const PORT = Number(process.env.PORT) || 10000;
const SECRET = process.env.SESSION_SECRET || crypto.randomBytes(32).toString('hex');
if (!process.env.SESSION_SECRET) console.warn('SESSION_SECRET is not set: sign-ins reset when the server restarts.');
const parse = s => { try { return JSON.parse(s); } catch { return null; } };
const webConfig = parse(process.env.FIREBASE_WEB_CONFIG || '');
const products = [{ id: 'firstlight', name: 'First Light', color: '#ffcc78', price: 100 }, { id: 'deepwave', name: 'Deep Wave', color: '#55e9f0', price: 150 }, { id: 'nightshift', name: 'Night Shift', color: '#c8a5ff', price: 200 }];
const prefKeys = { 'bp.auto': ['on', 'off'], 'bp.quality': ['low', 'medium', 'high'], 'bp.fps': ['30', '60'], 'bp.particles': ['on', 'off'], 'baseplate.motion': ['on', 'off'], 'baseplate.model': ['0', '1', '2'], 'bp.outfit': Array.from({ length: 11 }, (_, i) => String(i)) };

/* ---------- account storage: Firestore, or memory for local testing ---------- */
let verifyToken = null, store = null;
const serviceAccount = parse(process.env.FIREBASE_SERVICE_ACCOUNT || '');
if (serviceAccount && webConfig) {
  const admin = require('firebase-admin');
  admin.initializeApp({ credential: admin.credential.cert(serviceAccount) });
  const db = admin.firestore();
  verifyToken = async t => admin.auth().verifyIdToken(t);
  store = {
    get: async uid => { const d = await db.collection('players').doc(uid).get(); return d.exists ? d.data() : null; },
    create: async (uid, data) => { const ref = db.collection('players').doc(uid); return db.runTransaction(async tx => { const d = await tx.get(ref); if (d.exists) return d.data(); tx.set(ref, data); return data; }); },
    update: async (uid, fn) => { const ref = db.collection('players').doc(uid); return db.runTransaction(async tx => { const d = await tx.get(ref); if (!d.exists) throw failure(401, 'Sign in again.'); const next = fn(d.data()); tx.set(ref, next); return next; }); },
  };
  console.log('Accounts: Firebase project ' + serviceAccount.project_id);
} else if (process.env.BASEPLATE_DEV_ACCOUNTS && !process.env.RENDER) {
  // local testing only: tokens look like "dev:<uid>:<name>"
  const mem = new Map();
  verifyToken = async t => { const [k, uid, name] = String(t).split(':'); if (k !== 'dev' || !uid) throw Error('bad token'); return { uid, name, email: uid + '@dev.test' }; };
  store = { get: async uid => mem.get(uid) || null, create: async (uid, d) => { if (!mem.has(uid)) mem.set(uid, d); return mem.get(uid); }, update: async (uid, fn) => { const n = fn(structuredClone(mem.get(uid))); mem.set(uid, n); return n; } };
  console.log('Accounts: in-memory development store');
} else console.log('Accounts: off (guest play only). Add FIREBASE_WEB_CONFIG and FIREBASE_SERVICE_ACCOUNT to turn them on.');
const accountsOn = !!store;

/* ---------- helpers ---------- */
const failure = (status, message) => Object.assign(new Error(message), { status });
const json = (res, value, code = 200) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(value)); };
const cookie = (req, key) => (req.headers.cookie || '').split(';').map(s => s.trim()).find(s => s.startsWith(key + '='))?.slice(key.length + 1) || '';
const sign = v => crypto.createHmac('sha256', SECRET).update(v).digest('base64url');
const secure = req => req.headers['x-forwarded-proto'] === 'https';
function sessionUid(req) {
  const [uid, exp, sig] = decodeURIComponent(cookie(req, 'bp_s')).split('.');
  if (!uid || !exp || !sig || Number(exp) < Date.now()) return null;
  const good = sign(uid + '.' + exp);
  return sig.length === good.length && crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(good)) ? uid : null;
}
function setSession(req, res, uid) {
  const exp = Date.now() + 30 * 864e5, v = uid + '.' + exp + '.' + sign(uid + '.' + exp);
  res.setHeader('Set-Cookie', 'bp_s=' + encodeURIComponent(v) + '; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000' + (secure(req) ? '; Secure' : ''));
}
async function body(req) {
  let size = 0; const parts = [];
  for await (const c of req) { size += c.length; if (size > 16384) throw failure(413, 'Request too large.'); parts.push(c); }
  const b = parse(Buffer.concat(parts).toString()); if (!b || typeof b !== 'object' || Array.isArray(b)) throw failure(400, 'Invalid request.'); return b;
}
const profile = p => ({ name: p.name, credits: p.credits, badge: p.badge || '', prefs: p.prefs || {}, owned: p.owned || [], products });
const names = new Map(); // uid -> display name for match name tags

/* ---------- pages ---------- */
const pub = f => path.join(__dirname, 'public', f);
const pages = {};
function page(f) { if (!pages[f]) pages[f] = fs.readFileSync(pub(f), 'utf8'); return pages[f]; }
const files = {
  '/three.min.js': ['vendor/three.min.js', 'text/javascript; charset=utf-8'], '/firebase.min.js': ['vendor/firebase.min.js', 'text/javascript; charset=utf-8'],
  '/manifest.webmanifest': ['icons/manifest.webmanifest', 'application/manifest+json'], '/icon-192.png': ['icons/icon-192.png', 'image/png'], '/icon-512.png': ['icons/icon-512.png', 'image/png'], '/apple-touch-icon.png': ['icons/apple-touch-icon.png', 'image/png'],
};
const safeJSON = o => JSON.stringify(o).replace(/</g, '\\u003c');
const html = (res, s) => { res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(s); };

let attempts = [];
async function serve(req, res) {
  res.setHeader('X-Content-Type-Options', 'nosniff'); res.setHeader('Referrer-Policy', 'no-referrer'); res.setHeader('X-Frame-Options', 'DENY');
  if (secure(req)) res.setHeader('Strict-Transport-Security', 'max-age=15552000');
  const url = new URL(req.url, 'http://x'), route = url.pathname;
  if (req.method === 'GET') {
    if (route === '/health') return json(res, { app: 'BaseplateOnline', accounts: accountsOn, matches: match.matches.size });
    if (files[route]) { const [f, t] = files[route]; res.writeHead(200, { 'Content-Type': t, 'Cache-Control': 'max-age=3600' }); return res.end(fs.readFileSync(pub(f))); }
    if (route === '/play') return html(res, page('game.html'));
    if (route === '/guest') return html(res, page('device-preview.html'));
    if (route === '/') {
      const uid = accountsOn && sessionUid(req), p = uid && await store.get(uid);
      if (p) { names.set(uid, p.name); return html(res, page('lobby.html').replace('/*PROFILE*/null', () => safeJSON(profile(p)))); }
      return html(res, page('signin-online.html').replace('/*CONFIG*/null', () => safeJSON(accountsOn ? webConfig : null)));
    }
    throw failure(404, 'Page unavailable.');
  }
  const origin = req.headers.origin, host = req.headers.host;
  if (req.method !== 'POST' || (origin !== 'https://' + host && origin !== 'http://' + host) || !req.headers['content-type']?.startsWith('application/json')) throw failure(403, 'Open the game to continue.');
  const data = await body(req);
  if (route === '/api/session') {
    if (!accountsOn) throw failure(503, 'Accounts are not set up on this server yet. Play as a guest.');
    attempts = attempts.filter(t => t > Date.now() - 60000); if (attempts.length > 60) throw failure(429, 'Wait a minute before trying again.'); attempts.push(Date.now());
    let user; try { user = await verifyToken(String(data.idToken || '')); } catch { throw failure(401, 'Sign-in expired. Try again.'); }
    const wanted = String(data.name || user.name || (user.email || 'Player').split('@')[0]).replace(/[^\p{L}\p{N} _.\-]/gu, '').trim().slice(0, 16) || 'Player';
    const p = await store.create(user.uid, { name: wanted, credits: 300, badge: '', prefs: {}, owned: [], created: Date.now() });
    names.set(user.uid, p.name); setSession(req, res, user.uid); return json(res, { ok: true });
  }
  if (route === '/api/logout') { res.setHeader('Set-Cookie', 'bp_s=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0' + (secure(req) ? '; Secure' : '')); return json(res, { ok: true }); }
  const uid = accountsOn && sessionUid(req); if (!uid) throw failure(401, 'Sign in again.');
  if (route === '/api/preferences') {
    if (!Object.hasOwn(prefKeys, data.key) || !prefKeys[data.key].includes(String(data.value))) throw failure(400, 'Unknown setting.');
    await store.update(uid, p => ({ ...p, prefs: { ...(p.prefs || {}), [data.key]: String(data.value) } })); return json(res, { ok: true });
  }
  if (route === '/api/buy' || route === '/api/wear') {
    const product = products.find(o => o.id === data.item); if (!product) throw failure(400, 'Unknown badge.');
    const p = await store.update(uid, p => {
      const owned = (p.owned || []).includes(product.id);
      if (!owned && route === '/api/wear') throw failure(403, 'Unlock this badge first.');
      if (!owned && p.credits < product.price) throw failure(409, 'You need more credits for this badge.');
      return { ...p, credits: owned ? p.credits : p.credits - product.price, owned: owned ? p.owned : [...(p.owned || []), product.id], badge: product.id };
    });
    return json(res, profile(p));
  }
  throw failure(404, 'Unknown action.');
}
const server = http.createServer((q, r) => serve(q, r).catch(e => { if (!r.headersSent) json(r, { error: e.status ? e.message : 'Something went wrong. Try again.' }, e.status || 500); else r.end(); if (!e.status) console.error(e); }));
server.on('upgrade', (req, socket) => {
  const host = req.headers.host, origin = req.headers.origin;
  if (new URL(req.url, 'http://x').pathname !== '/ws' || (origin !== 'https://' + host && origin !== 'http://' + host)) { socket.destroy(); return; }
  const uid = accountsOn && sessionUid(req);
  match.acceptSocket(req, socket, { name: uid ? names.get(uid) : '' });
});
server.listen(PORT, () => console.log('Baseplate online on port ' + PORT));
