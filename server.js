// NiftyDojo data backend (API 1). Dhan is primary, Angel One is the backup. Node 22+, no packages.
// DATA ONLY: this file contains no order placement code. Order routes always refuse.
// Compatibility rule for later versions: never rename or remove a route, field or variable; only add.
const http = require('http'), crypto = require('crypto');
const VERSION = 'data-9.1', API = 1, E = process.env;
// 9.1 adds (nothing renamed or removed): /stream (live push of book + tape, Server-Sent Events) and /micro (per-second rows for the app's micro score).
const CFG = {
  port: +E.PORT || 3000, appKey: E.APP_KEY || '',
  dhan: { id: E.DHAN_CLIENT_ID || '', pin: E.DHAN_PIN || '', totp: E.DHAN_TOTP_SECRET || '', token: E.DHAN_ACCESS_TOKEN || '' },
  angel: { key: E.ANGEL_API_KEY || E.API_KEY || '', code: E.ANGEL_CLIENT_CODE || E.CLIENT_CODE || '', pin: E.ANGEL_PIN || E.PIN || '', totp: E.ANGEL_TOTP_SECRET || E.TOTP_SECRET || '' },
  // overridable only so the server can be tested against a fake broker
  url: { dapi: E.DHAN_API || 'https://api.dhan.co/v2', dauth: E.DHAN_AUTH || 'https://auth.dhan.co', dcsv: E.DHAN_MASTER || 'https://images.dhan.co/api-data/api-scrip-master.csv',
    feed: E.DHAN_FEED || 'wss://api-feed.dhan.co', d200: E.DHAN_DEPTH || 'wss://full-depth-api.dhan.co/',
    aapi: E.ANGEL_API || 'https://apiconnect.angelone.in', amaster: E.ANGEL_MASTER || 'https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json' }
};
const INDEX = {
  NIFTY: { id: 13, step: 50, lot: 65, fno: 'NSE_FNO', exch: 'NSE', aSeg: 'NSE', aFno: 'NFO', aTok: '99926000' },
  SENSEX: { id: 51, step: 100, lot: 20, fno: 'BSE_FNO', exch: 'BSE', aSeg: 'BSE', aFno: 'BFO', aTok: '99919000' }
};
const VIX = { dhan: 21, angel: '99926017' };
const sleep = ms => new Promise(r => setTimeout(r, ms));
const istDate = (t = Date.now()) => new Date(t + 19800000).toISOString().slice(0, 10);
const istStamp = t => new Date(t + 19800000).toISOString().slice(0, 16).replace('T', ' ');
const num = v => Number.isFinite(+v) ? +v : 0;
const log = (...a) => console.log(istStamp(Date.now()), ...a);

/* ---------- helpers: one-at-a-time spacing, short cache, TOTP ---------- */
const lanes = {};
function spaced(name, gap, fn) {
  const l = lanes[name] || (lanes[name] = { tail: Promise.resolve(), last: 0 });
  const run = l.tail.then(async () => { const w = l.last + gap - Date.now(); if (w > 0) await sleep(w); l.last = Date.now(); return fn(); });
  l.tail = run.catch(() => {});
  return run;
}
const cache = new Map();
function cached(key, ttl, fn) {
  let c = cache.get(key);
  if (c && (c.busy || Date.now() - c.at < ttl)) return c.p;
  c = { at: Date.now(), busy: true };
  c.p = fn().then(v => { c.busy = false; c.at = Date.now(); return v; }, e => { cache.delete(key); throw e; });
  cache.set(key, c);
  if (cache.size > 300) cache.delete(cache.keys().next().value);
  return c.p;
}
function totp(secret) {
  const A = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
  let bits = '';
  for (const ch of secret.replace(/[\s=-]/g, '').toUpperCase()) { const i = A.indexOf(ch); if (i < 0) throw new Error('TOTP secret is not a base32 key'); bits += i.toString(2).padStart(5, '0'); }
  const key = Buffer.from((bits.match(/.{8}/g) || []).map(b => parseInt(b, 2)));
  const msg = Buffer.alloc(8); msg.writeBigUInt64BE(BigInt(Math.floor(Date.now() / 30000)));
  const h = crypto.createHmac('sha1', key).update(msg).digest(), o = h[19] & 15;
  return String((h.readUInt32BE(o) & 0x7fffffff) % 1e6).padStart(6, '0');
}
async function getJson(url, opt = {}) {
  const r = await fetch(url, Object.assign({ signal: AbortSignal.timeout(15000) }, opt));
  const text = await r.text();
  let j; try { j = JSON.parse(text); } catch (e) { throw Object.assign(new Error('HTTP ' + r.status + ' with no JSON'), { status: r.status }); }
  if (!r.ok) throw Object.assign(new Error(j.errorMessage || j.message || j.errorType || 'HTTP ' + r.status), { status: r.status, code: j.errorCode });
  return j;
}
async function eachPiece(url, sep, fn) { // reads a very large file piece by piece, so memory stays small
  const r = await fetch(url, { signal: AbortSignal.timeout(120000) });
  if (!r.ok) throw new Error('Instrument list HTTP ' + r.status);
  const dec = new TextDecoder(); let rest = '';
  for await (const chunk of r.body) { rest += dec.decode(chunk, { stream: true }); const parts = rest.split(sep); rest = parts.pop(); parts.forEach(fn); }
  if (rest) fn(rest);
}

/* ---------- Dhan ---------- */
const dh = { token: CFG.dhan.token, err: '', triedAt: 0, login: null, downUntil: 0, master: null, masterDay: '', masterP: null };
const dhanOn = () => !!(CFG.dhan.id && (CFG.dhan.token || (CFG.dhan.pin && CFG.dhan.totp)));
async function dhanLogin() {
  if (dh.token) return dh.token;
  if (dh.login) return dh.login;
  if (!CFG.dhan.pin || !CFG.dhan.totp) throw new Error('Dhan access token expired. Set DHAN_PIN and DHAN_TOTP_SECRET');
  if (Date.now() - dh.triedAt < 125000) throw new Error(dh.err || 'Waiting before the next Dhan login');
  dh.triedAt = Date.now();
  dh.login = (async () => {
    const q = new URLSearchParams({ dhanClientId: CFG.dhan.id, pin: CFG.dhan.pin, totp: totp(CFG.dhan.totp) });
    const j = await getJson(CFG.url.dauth + '/app/generateAccessToken?' + q, { method: 'POST' });
    if (!j.accessToken) throw new Error(j.message || j.errorMessage || 'Dhan login refused');
    dh.token = j.accessToken; dh.err = ''; log('Dhan login ok'); return dh.token;
  })().catch(e => { dh.err = 'Dhan login: ' + e.message; throw new Error(dh.err); }).finally(() => { dh.login = null; });
  return dh.login;
}
async function dhan(path, body, lane, gap) {
  const token = await dhanLogin();
  return spaced(lane, gap, async () => {
    try {
      return await getJson(CFG.url.dapi + path, { method: 'POST', headers: { 'access-token': token, 'client-id': CFG.dhan.id, 'Content-Type': 'application/json', Accept: 'application/json' }, body: JSON.stringify(body) });
    } catch (e) {
      if (e.status == 401 || e.code == 'DH-901') { if (dh.token == token) { dh.token = ''; closeSockets(); } dh.err = 'Dhan token rejected'; }
      throw e;
    }
  });
}
function dhanMaster() {
  if (dh.master && dh.masterDay == istDate()) return Promise.resolve(dh.master);
  if (dh.masterP) return dh.masterP;
  dh.masterP = (async () => {
    const m = { opt: {}, fut: {} }; let head = null;
    await eachPiece(CFG.url.dcsv, '\n', line => {
      const c = line.replace(/\r$/, '').split(',');
      if (!head) { head = {}; c.forEach((h, i) => head[h.trim()] = i); return; }
      const inst = c[head.SEM_INSTRUMENT_NAME];
      if (inst != 'OPTIDX' && inst != 'FUTIDX') return;
      const name = (c[head.SEM_TRADING_SYMBOL] || '').split('-')[0], I = INDEX[name];
      if (!I || c[head.SEM_EXM_EXCH_ID] != I.exch) return;
      const exp = c[head.SEM_EXPIRY_DATE].slice(0, 10), id = c[head.SEM_SMST_SECURITY_ID];
      if (inst == 'FUTIDX') (m.fut[name] || (m.fut[name] = [])).push({ exp, id });
      else m.opt[[name, exp, Math.round(+c[head.SEM_STRIKE_PRICE]), c[head.SEM_OPTION_TYPE]].join()] = id;
    });
    if (!Object.keys(m.opt).length) throw new Error('Dhan instrument list had no index options');
    for (const k in m.fut) m.fut[k].sort((a, b) => a.exp.localeCompare(b.exp));
    dh.master = m; dh.masterDay = istDate(); return m;
  })().finally(() => { dh.masterP = null; });
  return dh.masterP;
}
const dhanExpiries = I => cached('dx' + I, 3600000, async () => {
  const j = await dhan('/optionchain/expirylist', { UnderlyingScrip: INDEX[I].id, UnderlyingSeg: 'IDX_I' }, 'dchainx' + I, 3100);
  const list = (j.data || []).filter(d => d >= istDate()).sort();
  if (!list.length) throw new Error('Dhan sent no expiry dates');
  return list;
});
const dhanIndexQuotes = () => cached('diq', 2500, async () => {
  const j = await dhan('/marketfeed/quote', { IDX_I: [INDEX.NIFTY.id, INDEX.SENSEX.id, VIX.dhan] }, 'dquote', 1100);
  return (j.data && j.data.IDX_I) || {};
});
async function dhanState(index, wanted) {
  const I = INDEX[index], expiries = await dhanExpiries(index);
  const expiry = expiries.includes(wanted) ? wanted : expiries[0];
  const [chain, quotes] = await Promise.all([
    cached('dc' + index + expiry, 3000, async () => (await dhan('/optionchain', { UnderlyingScrip: I.id, UnderlyingSeg: 'IDX_I', Expiry: expiry }, 'dchain' + index + expiry, 3100)).data),
    dhanIndexQuotes()]);
  const q = quotes[I.id] || {}, spot = num(q.last_price) || num(chain.last_price), ohlc = q.ohlc || {};
  if (!spot) throw new Error('Dhan sent no index price');
  const atm = Math.round(spot / I.step) * I.step, byStrike = {};
  for (const k in chain.oc) byStrike[Math.round(+k)] = chain.oc[k];
  const leg = o => o && { ltp: num(o.last_price), bid: num(o.top_bid_price), ask: num(o.top_ask_price), oi: num(o.oi), poi: num(o.previous_oi), vol: num(o.volume), prev: num(o.previous_close_price), iv: num(o.implied_volatility) };
  const rows = [];
  for (let k = atm - 20 * I.step; k <= atm + 20 * I.step; k += I.step) { const s = byStrike[k]; if (s) rows.push({ k, CE: leg(s.ce), PE: leg(s.pe) }); }
  if (!rows.length) throw new Error('Dhan option chain is empty');
  return { spot, prev: num(ohlc.close) || spot, open: num(ohlc.open) || spot, high: num(ohlc.high) || spot, low: num(ohlc.low) || spot, vix: num((quotes[VIX.dhan] || {}).last_price), expiry, expiries, rows };
}
async function dhanInstrument(index, type, strike, expiry) {
  const I = INDEX[index];
  if (type == 'IDX') return { id: String(I.id), seg: 'IDX_I', inst: 'INDEX' };
  const m = await dhanMaster();
  if (type == 'FUT') { const f = (m.fut[index] || []).find(x => x.exp >= istDate()); if (!f) throw new Error('No future found'); return { id: f.id, seg: I.fno, inst: 'FUTIDX' }; }
  const exp = expiry || (await dhanExpiries(index))[0], id = m.opt[[index, exp, Math.round(strike), type].join()];
  if (!id) throw new Error('No ' + index + ' ' + strike + ' ' + type + ' for ' + exp);
  return { id, seg: I.fno, inst: 'OPTIDX' };
}
async function dhanCandles(index, type, strike, expiry) {
  const x = await dhanInstrument(index, type, strike, expiry), now = Date.now();
  const j = await dhan('/charts/intraday', { securityId: x.id, exchangeSegment: x.seg, instrument: x.inst, interval: '1', oi: false, fromDate: istDate(now - 7 * 864e5) + ' 09:15:00', toDate: istStamp(now + 60000) + ':00' }, 'dhist', 250);
  return (j.timestamp || []).map((t, i) => [t, j.open[i], j.high[i], j.low[i], j.close[i], (j.volume || [])[i] || 0]);
}

/* ---------- Dhan live feed (ticks) and 200-level book ---------- */
const ticks = new Map();      // securityId -> {ltp, vol, bid, ask, bids, asks, at, tape}
const books = new Map();      // securityId -> 200-level socket and its latest book
const feed = { ws: null, up: false, at: 0, subs: new Map(), retryAt: 0 };
const spots = new Map();      // index securityId -> {ltp, at} (from the same feed)
let lastTapeT = 0;
const wsUrl = base => base + '?' + (base == CFG.url.feed ? 'version=2&' : '') + new URLSearchParams({ token: dh.token, clientId: CFG.dhan.id, authType: '2' });
function onTick(buf) {
  if (buf.length < 8) return;
  const code = buf.readUInt8(0);
  if (buf.readUInt8(3) == 0 && (code == 2 || code == 4 || code == 8) && buf.length >= 12) { const sp = buf.readFloatLE(8); if (sp > 0) spots.set(String(buf.readUInt32LE(4)), { ltp: +sp.toFixed(2), at: Date.now() }); } // IDX_I: index price
  if (code == 5 && buf.length >= 12) { const o = ticks.get(String(buf.readUInt32LE(4))); if (o) o.oi = buf.readUInt32LE(8); return; } // 5 = OI packet
  if (code != 8 || buf.length < 162) return; // 8 = Full packet
  const id = String(buf.readUInt32LE(4)), ltp = buf.readFloatLE(8), vol = buf.readUInt32LE(22);
  const t = ticks.get(id) || { tape: [], bid: 0, ask: 0, vol: null, ltp: 0, side: 1 };
  if (t.vol != null && vol > t.vol) {
    const s = t.ask && ltp >= t.ask - 0.001 ? 1 : t.bid && ltp <= t.bid + 0.001 ? -1 : ltp > t.ltp ? 1 : ltp < t.ltp ? -1 : t.side;
    lastTapeT = Math.max(Date.now(), lastTapeT + 1); // the app drops trades that share a time stamp
    t.tape.unshift({ t: lastTapeT / 1000, p: +ltp.toFixed(2), q: vol - t.vol, s }); t.side = s;
    if (t.tape.length > 300) t.tape.length = 300;
  }
  const bids = [], asks = [];
  for (let i = 0; i < 5; i++) {
    const o = 62 + i * 20, bp = +buf.readFloatLE(o + 12).toFixed(2), ap = +buf.readFloatLE(o + 16).toFixed(2);
    if (bp > 0) bids.push([bp, buf.readUInt32LE(o), buf.readUInt16LE(o + 8)]);
    if (ap > 0) asks.push([ap, buf.readUInt32LE(o + 4), buf.readUInt16LE(o + 10)]);
  }
  Object.assign(t, { ltp: +ltp.toFixed(2), vol, bids, asks, bid: bids[0] ? bids[0][0] : 0, ask: asks[0] ? asks[0][0] : 0, at: Date.now(),
    atp: +buf.readFloatLE(18).toFixed(2), tsq: buf.readUInt32LE(26), tbq: buf.readUInt32LE(30), oi: buf.readUInt32LE(34) });
  ticks.set(id, t);
}
function sendSubs(list) {
  if (feed.ws && feed.ws.readyState == 1 && list.length)
    feed.ws.send(JSON.stringify({ RequestCode: 21, InstrumentCount: list.length, InstrumentList: list.map(([id, seg]) => ({ ExchangeSegment: seg, SecurityId: id })) }));
}
function openFeed() {
  if (!dh.token || (feed.ws && feed.ws.readyState < 2) || Date.now() < feed.retryAt) return;
  feed.retryAt = Date.now() + 10000;
  const ws = feed.ws = new WebSocket(wsUrl(CFG.url.feed)); ws.binaryType = 'arraybuffer';
  ws.onopen = () => { feed.up = true; sendSubs([...feed.subs]); };
  ws.onmessage = m => { if (typeof m.data == 'string') return; feed.at = Date.now(); onTick(Buffer.from(m.data)); };
  ws.onclose = ws.onerror = () => { if (feed.ws == ws) feed.up = false; };
}
function onDepth(b, buf) { // header: int16 length, u8 code (41 bid, 51 ask, 50 disconnect), u8 segment, int32 id, u32 rows
  let p = 0;
  while (p + 12 <= buf.length) {
    const len = buf.readInt16LE(p), code = buf.readUInt8(p + 2), rows = buf.readUInt32LE(p + 8);
    if (code == 50) { b.err = 'Dhan closed the depth socket, code ' + rows; b.retryAt = Date.now() + 60000; return; }
    if (len < 12) return;
    if (code == 41 || code == 51) {
      const n = Math.min(rows, 200, Math.floor((Math.min(len, buf.length - p) - 12) / 16)), out = [];
      for (let i = 0; i < n; i++) { const o = p + 12 + i * 16, price = buf.readDoubleLE(o); if (price > 0) out.push([+price.toFixed(2), buf.readUInt32LE(o + 8), buf.readUInt32LE(o + 12)]); }
      if (code == 41) { b.bids = out; b.bidAt = Date.now(); } else { b.asks = out; b.askAt = Date.now(); }
    }
    p += len;
  }
}
function watchTicks(id, seg) { // ticks only (no 200-level book)
  if (!feed.subs.has(id)) {
    feed.subs.set(id, seg); sendSubs([[id, seg]]);
    if (feed.subs.size > 60) { const old = feed.subs.keys().next().value; feed.subs.delete(old); ticks.delete(old); }
  }
  openFeed();
}
function watch(id, seg) {
  watchTicks(id, seg);
  if (seg != 'NSE_FNO' || !dh.token) return null; // Dhan has no 200-level book for BSE
  let b = books.get(id);
  if (!b) {
    if (books.size >= 3) { const [oldId, old] = [...books].sort((x, y) => x[1].used - y[1].used)[0]; if (old.ws) old.ws.close(); books.delete(oldId); }
    books.set(id, b = { ws: null, bids: [], asks: [], bidAt: 0, askAt: 0, retryAt: 0, used: 0, err: '' });
  }
  b.used = Date.now();
  if ((!b.ws || b.ws.readyState > 1) && Date.now() >= b.retryAt) {
    b.retryAt = Date.now() + 8000;
    const ws = b.ws = new WebSocket(wsUrl(CFG.url.d200)); ws.binaryType = 'arraybuffer';
    ws.onopen = () => ws.send(JSON.stringify({ RequestCode: 23, ExchangeSegment: seg, SecurityId: id }));
    ws.onmessage = m => { if (typeof m.data != 'string') onDepth(b, Buffer.from(m.data)); };
    ws.onerror = () => {};
  }
  return b;
}
function closeSockets() {
  if (feed.ws) try { feed.ws.close(); } catch (e) {}
  for (const b of books.values()) if (b.ws) try { b.ws.close(); } catch (e) {}
  books.clear(); feed.ws = null; feed.up = false; feed.retryAt = 0;
}
setInterval(() => { for (const [id, b] of books) if (Date.now() - b.used > 90000) { if (b.ws) try { b.ws.close(); } catch (e) {} books.delete(id); } }, 30000).unref();

async function dhanDepth(index, type, strike, expiry) {
  const x = await dhanInstrument(index, type, strike, expiry), b = watch(x.id, x.seg), t = ticks.get(x.id);
  const fresh = at => Date.now() - at < 6000;
  let bids, asks, src, at, ltp = t && t.ltp;
  if (b && fresh(b.bidAt) && fresh(b.askAt) && b.bids.length) { bids = b.bids; asks = b.asks; src = 200; at = Math.min(b.bidAt, b.askAt); }
  else if (t && fresh(t.at) && t.bids.length) { bids = t.bids; asks = t.asks; src = 5; at = t.at; }
  else {
    const q = await cached('dq' + x.id, 1500, async () => ((await dhan('/marketfeed/quote', { [x.seg]: [+x.id] }, 'dquote', 1100)).data[x.seg] || {})[x.id]);
    if (!q) throw new Error('Dhan sent no quote');
    const side = a => (a || []).filter(r => r.price > 0).map(r => [r.price, r.quantity, r.orders]);
    bids = side(q.depth && q.depth.buy); asks = side(q.depth && q.depth.sell); src = 5; at = Date.now(); ltp = num(q.last_price);
  }
  return { bids, asks, src, at, ltp: ltp || (bids[0] && bids[0][0]) || 0, key: 'dhan:' + x.id, tape: t ? t.tape : [] };
}

/* ---------- 9.1: per-second recorder for /micro (Dhan live feed only) ---------- */
// row: [istSec, ltp, bid, ask, bidQty20, askQty20, bidQty5, askQty5, buyQty, sellQty, spot, oi, oppositeOi, iv]  (same order the app uses)
const REC = new Map();        // securityId -> {rows, idx, opp, used, tapeT}
const istSec = (t = Date.now()) => ((t + 19800000) % 864e5) / 1000;
function recOn(id, index, opp) {
  let r = REC.get(id);
  if (!r) {
    if (REC.size >= 16) { const [oldId] = [...REC].sort((x, y) => x[1].used - y[1].used)[0]; REC.delete(oldId); }
    REC.set(id, r = { rows: [], idx: index, opp: opp || '', used: 0, tapeT: Date.now() / 1000 });
  }
  if (opp) r.opp = opp;
  r.used = Date.now();
  watchTicks(String(INDEX[index].id), 'IDX_I'); // index price for the spot column
  return r;
}
function recTick() {
  const now = Date.now(), sec = +istSec(now).toFixed(3);
  for (const [id, r] of REC) {
    if (now - r.used > 900000) { REC.delete(id); continue; }
    const t = ticks.get(id);
    if (!t || now - t.at > 5000 || !(t.ltp > 0)) continue;
    const b = books.get(id), fresh = b && now - b.bidAt < 6000 && now - b.askAt < 6000 && b.bids.length;
    const bids = fresh ? b.bids : t.bids, asks = fresh ? b.asks : t.asks, sum = (a, n) => a.slice(0, n).reduce((s, x) => s + x[1], 0);
    let bq = 0, sq = 0, top = r.tapeT;
    for (const x of t.tape) { if (x.t <= r.tapeT) break; if (x.s > 0) bq += x.q; else if (x.s < 0) sq += x.q; top = Math.max(top, x.t); }
    r.tapeT = top;
    const sp = spots.get(String(INDEX[r.idx].id)), o = r.opp && ticks.get(r.opp);
    r.rows.push([sec, t.ltp, t.bid || null, t.ask || null, sum(bids, 20), sum(asks, 20), sum(bids, 5), sum(asks, 5), bq, sq,
      sp && now - sp.at < 30000 ? sp.ltp : null, t.oi || null, (o && o.oi) || null, null]);
    if (r.rows.length > 1800) r.rows.splice(0, r.rows.length - 1800);
  }
}
setInterval(recTick, 1000).unref();
async function recFor(index, type, strike, expiry) { // starts recording this option (and the opposite leg's ticks, for its OI)
  const x = await dhanInstrument(index, type, strike, expiry);
  let opp = '';
  if (type == 'CE' || type == 'PE') { try { const y = await dhanInstrument(index, type == 'CE' ? 'PE' : 'CE', strike, expiry); opp = y.id; watchTicks(y.id, y.seg); } catch (e) {} }
  watchTicks(x.id, x.seg);
  return { x, r: recOn(x.id, index, opp) };
}

/* ---------- 9.1: /stream, live push of the same data /depth gives (Server-Sent Events) ---------- */
const streams = new Set();
function stream(u, req, res) {
  let a;
  try { a = argsOf(u); } catch (e) { res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); return res.end(JSON.stringify({ ok: false, error: e.message })); }
  if (a[1] == 'IDX') a[1] = 'FUT';
  const levels = Math.max(1, Math.min(200, +u.searchParams.get('levels') || 60)), gap = Math.max(150, Math.min(2000, +u.searchParams.get('ms') || 250));
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
  res.write('retry: 2000\n\n');
  const me = { res, on: true, at: Date.now() };
  if (streams.size >= 8) { const old = [...streams].sort((x, y) => x.at - y.at)[0]; old.on = false; try { old.res.end(); } catch (e) {} streams.delete(old); }
  streams.add(me);
  const stop = () => { me.on = false; streams.delete(me); };
  res.on('close', stop); // (req 'close' fires as soon as the request body is read, so only res counts)
  let seq = 0, sentT = 0, lastKey = '', lastSend = 0, recAt = 0;
  (async () => {
    while (me.on) {
      const t0 = Date.now();
      try {
        const r = await either(() => dhanDepth(...a), () => angelDepth(...a)), d = r.data;
        if (r.source == 'dhan' && a[1] != 'FUT' && t0 - recAt > 30000) { recAt = t0; recFor(...a).catch(() => {}); }
        const tape = (d.tape || []).filter(x => x.t > sentT).slice(0, sentT ? 300 : 60);
        if (d.tape && d.tape.length) sentT = Math.max(sentT, d.tape[0].t);
        const key = d.at + '|' + d.ltp + '|' + (d.bids[0] || []).join() + '|' + (d.asks[0] || []).join();
        if (key != lastKey || tape.length || t0 - lastSend > 5000) {
          lastKey = key; lastSend = t0;
          const sp = spots.get(String(INDEX[a[0]].id));
          res.write('data: ' + JSON.stringify({ ok: true, ...d, bids: d.bids.slice(0, levels), asks: d.asks.slice(0, levels), tape, source: r.source, note: r.note, spot: sp && t0 - sp.at < 30000 ? sp.ltp : 0, seq: ++seq, sent: t0 }) + '\n\n');
        }
      } catch (e) {
        if (me.on) res.write('event: err\ndata: ' + JSON.stringify({ ok: false, error: e.message }) + '\n\n');
        await sleep(2000);
      }
      await sleep(Math.max(20, gap - (Date.now() - t0)));
    }
  })();
}
setInterval(() => { for (const s of streams) try { s.res.write(': keep-alive\n\n'); } catch (e) {} }, 15000).unref();

/* ---------- Angel One (backup) ---------- */
const an = { jwt: '', day: '', err: '', triedAt: 0, login: null, master: null, masterDay: '', masterP: null, firstOi: new Map() };
const angelOn = () => !!(CFG.angel.key && CFG.angel.code && CFG.angel.pin && CFG.angel.totp);
const anHead = jwt => Object.assign({ 'Content-Type': 'application/json', Accept: 'application/json', 'X-UserType': 'USER', 'X-SourceID': 'WEB', 'X-ClientLocalIP': '127.0.0.1', 'X-ClientPublicIP': '127.0.0.1', 'X-MACAddress': '00:00:00:00:00:00', 'X-PrivateKey': CFG.angel.key }, jwt ? { Authorization: 'Bearer ' + jwt } : {});
async function angelLogin() {
  if (an.jwt && an.day == istDate()) return an.jwt;
  if (an.login) return an.login;
  if (Date.now() - an.triedAt < 30000) throw new Error(an.err || 'Waiting before the next Angel One login');
  an.triedAt = Date.now();
  an.login = (async () => {
    const j = await getJson(CFG.url.aapi + '/rest/auth/angelbroking/user/v1/loginByPassword', { method: 'POST', headers: anHead(), body: JSON.stringify({ clientcode: CFG.angel.code, password: CFG.angel.pin, totp: totp(CFG.angel.totp) }) });
    if (!j.data || !j.data.jwtToken) throw new Error(j.message || 'refused');
    an.jwt = j.data.jwtToken.replace(/^Bearer\s+/, ''); an.day = istDate(); an.err = ''; log('Angel One login ok'); return an.jwt;
  })().catch(e => { an.err = 'Angel One login: ' + e.message; throw new Error(an.err); }).finally(() => { an.login = null; });
  return an.login;
}
async function angel(path, body, lane, gap) {
  const jwt = await angelLogin();
  return spaced(lane, gap, async () => {
    const j = await getJson(CFG.url.aapi + path, { method: 'POST', headers: anHead(jwt), body: JSON.stringify(body) });
    if (j.status === false || j.success === false) { if (/AG8001|AG8002|AB1010|AB8050|AB8051/.test(j.errorcode || j.errorCode || '')) an.jwt = ''; throw new Error('Angel One: ' + j.message); }
    return j.data;
  });
}
const MON = { JAN: '01', FEB: '02', MAR: '03', APR: '04', MAY: '05', JUN: '06', JUL: '07', AUG: '08', SEP: '09', OCT: '10', NOV: '11', DEC: '12' };
function angelMaster() {
  if (an.master && an.masterDay == istDate()) return Promise.resolve(an.master);
  if (an.masterP) return an.masterP;
  an.masterP = (async () => {
    const m = { opt: {}, fut: {}, exp: { NIFTY: new Set(), SENSEX: new Set() } };
    await eachPiece(CFG.url.amaster, '}', piece => {
      if (!/"(OPTIDX|FUTIDX)"/.test(piece) || !/"name":\s*"(NIFTY|SENSEX)"/.test(piece)) return;
      const o = JSON.parse(piece.slice(piece.indexOf('{')) + '}'), I = INDEX[o.name];
      if (o.exch_seg != I.aFno || !MON[o.expiry.slice(2, 5)]) return;
      const exp = o.expiry.slice(5) + '-' + MON[o.expiry.slice(2, 5)] + '-' + o.expiry.slice(0, 2);
      if (exp < istDate()) return;
      if (o.instrumenttype == 'FUTIDX') (m.fut[o.name] || (m.fut[o.name] = [])).push({ exp, id: o.token });
      else { m.exp[o.name].add(exp); m.opt[[o.name, exp, Math.round(o.strike / 100), o.symbol.slice(-2)].join()] = o.token; }
    });
    if (!Object.keys(m.opt).length) throw new Error('Angel One instrument list had no index options');
    for (const k in m.fut) m.fut[k].sort((a, b) => a.exp.localeCompare(b.exp));
    an.master = m; an.masterDay = istDate(); return m;
  })().finally(() => { an.masterP = null; });
  return an.masterP;
}
async function angelQuotes(map) { // {NSE:[tokens], NFO:[tokens]} -> by token, 50 per call, 1 call a second
  const all = [], out = {};
  for (const ex in map) for (const t of map[ex]) all.push([ex, t]);
  for (let i = 0; i < all.length; i += 50) {
    const ex = {};
    for (const [e, t] of all.slice(i, i + 50)) (ex[e] || (ex[e] = [])).push(t);
    const d = await angel('/rest/secure/angelbroking/market/v1/quote/', { mode: 'FULL', exchangeTokens: ex }, 'aquote', 1050);
    for (const q of (d && d.fetched) || []) out[q.symbolToken] = q;
  }
  return out;
}
async function angelState(index, wanted) {
  const I = INDEX[index], m = await angelMaster(), expiries = [...m.exp[index]].sort();
  const expiry = expiries.includes(wanted) ? wanted : expiries[0];
  return cached('as' + index + expiry, 2500, async () => {
    const base = (await angelQuotes({ NSE: index == 'NIFTY' ? [I.aTok, VIX.angel] : [VIX.angel], ...(index == 'SENSEX' ? { BSE: [I.aTok] } : {}) }));
    const q = base[I.aTok];
    if (!q) throw new Error('Angel One sent no index price');
    const spot = num(q.ltp), atm = Math.round(spot / I.step) * I.step, want = [];
    for (let k = atm - 20 * I.step; k <= atm + 20 * I.step; k += I.step) for (const t of ['CE', 'PE']) { const id = m.opt[[index, expiry, k, t].join()]; if (id) want.push({ k, t, id }); }
    const got = await angelQuotes({ [I.aFno]: want.map(w => w.id) }), rows = new Map();
    for (const w of want) {
      const o = got[w.id]; if (!o) continue;
      const d = o.depth || {}, oi = num(o.opnInterest), fk = istDate() + w.id;
      if (!an.firstOi.has(fk)) an.firstOi.set(fk, oi); // Angel gives no previous-day OI here
      const r = rows.get(w.k) || { k: w.k };
      r[w.t] = { ltp: num(o.ltp), bid: num(d.buy && d.buy[0] && d.buy[0].price), ask: num(d.sell && d.sell[0] && d.sell[0].price), oi, poi: an.firstOi.get(fk), vol: num(o.tradeVolume), prev: num(o.close), iv: 0 };
      rows.set(w.k, r);
    }
    if (!rows.size) throw new Error('Angel One option quotes are empty');
    return { spot, prev: num(q.close) || spot, open: num(q.open) || spot, high: num(q.high) || spot, low: num(q.low) || spot, vix: num((base[VIX.angel] || {}).ltp), expiry, expiries, rows: [...rows.values()].sort((a, b) => a.k - b.k) };
  });
}
async function angelInstrument(index, type, strike, expiry) {
  const I = INDEX[index];
  if (type == 'IDX') return { id: I.aTok, ex: I.aSeg };
  const m = await angelMaster();
  if (type == 'FUT') { const f = (m.fut[index] || [])[0]; if (!f) throw new Error('No future found'); return { id: f.id, ex: I.aFno }; }
  const exp = expiry || [...m.exp[index]].sort()[0], id = m.opt[[index, exp, Math.round(strike), type].join()];
  if (!id) throw new Error('No ' + index + ' ' + strike + ' ' + type + ' for ' + exp);
  return { id, ex: I.aFno };
}
async function angelCandles(index, type, strike, expiry) {
  const x = await angelInstrument(index, type, strike, expiry), now = Date.now();
  const d = await angel('/rest/secure/angelbroking/historical/v1/getCandleData', { exchange: x.ex, symboltoken: x.id, interval: 'ONE_MINUTE', fromdate: istDate(now - 7 * 864e5) + ' 09:15', todate: istStamp(now + 60000) }, 'ahist', 400);
  return (d || []).map(c => [Math.floor(Date.parse(c[0]) / 1000), c[1], c[2], c[3], c[4], c[5] || 0]);
}
async function angelDepth(index, type, strike, expiry) {
  const x = await angelInstrument(index, type, strike, expiry);
  return cached('aq' + x.id, 1200, async () => {
    const q = (await angelQuotes({ [x.ex]: [x.id] }))[x.id];
    if (!q) throw new Error('Angel One sent no quote');
    const side = a => (a || []).filter(r => r.price > 0).map(r => [r.price, r.quantity, r.orders]);
    return { bids: side(q.depth && q.depth.buy), asks: side(q.depth && q.depth.sell), src: 5, at: Date.now(), ltp: num(q.ltp), key: 'angel:' + x.id, tape: [] };
  });
}

/* ---------- primary / backup ---------- */
async function either(fromDhan, fromAngel) {
  let first = null;
  if (dhanOn() && Date.now() >= dh.downUntil) {
    try { return { data: await fromDhan(), source: 'dhan', note: '' }; }
    catch (e) {
      first = e.message;
      if (!/^No /.test(first)) { dh.downUntil = Date.now() + 20000; dh.err = first; log('Dhan failed:', first); }
    }
  }
  if (angelOn()) {
    try { return { data: await fromAngel(), source: 'angel', note: dhanOn() ? 'Dhan failed (' + (first || dh.err) + '), using Angel One' : '' }; }
    catch (e) { throw new Error((first || dh.err ? 'Dhan: ' + (first || dh.err) + ' | ' : '') + e.message); }
  }
  throw new Error(first || (dhanOn() ? dh.err || 'Dhan is not answering' : 'No broker set. Add the DHAN_ or ANGEL_ variables on the server'));
}

/* ---------- routes ---------- */
const events = [];
const limits = { maxLots: 0, maxLossDay: 0, maxOrdersDay: 0, squareOff: '-' };
const NO_ORDERS = 'This backend is data only and cannot place orders. Keep Order route on "Practice in this app".';
function argsOf(u) {
  const index = (u.searchParams.get('index') || 'NIFTY').toUpperCase(), type = (u.searchParams.get('type') || 'IDX').toUpperCase();
  const strike = +u.searchParams.get('strike') || 0, expiry = u.searchParams.get('expiry') || '';
  if (!INDEX[index]) throw new Error('Only NIFTY and SENSEX are supported');
  if (!['IDX', 'CE', 'PE', 'FUT'].includes(type)) throw new Error('Unknown type ' + type);
  if ((type == 'CE' || type == 'PE') && !strike) throw new Error('Strike is missing');
  return [index, type, strike, expiry];
}
const routes = {
  '/health': async () => ({ ok: true, version: VERSION, api: API, mode: 'paper', orders: false,
    dhan: { configured: dhanOn(), tokenOk: !!dh.token, tokenErr: dh.err },
    angel: { configured: angelOn(), err: an.err },
    live: { feed: { up: feed.up && Date.now() - feed.at < 30000 }, depth200: [...books.values()].filter(b => Date.now() - b.bidAt < 10000).length },
    stream: true, micro: true, streams: streams.size, recording: REC.size }),
  '/state': async u => {
    const [index] = argsOf(u), wanted = u.searchParams.get('expiry') || '';
    const r = await either(() => dhanState(index, wanted), () => angelState(index, wanted));
    return { ok: true, api: API, index, lot: INDEX[index].lot, ...r.data, atr: 0, source: r.source, note: r.note, ticks: feed.up && Date.now() - feed.at < 5000,
      broker: { mode: 'paper', killed: false, limits, day: { total: 0, entries: 0 } } };
  },
  '/candles': async u => {
    const a = argsOf(u), r = await cached('c' + a.join(), 15000, () => either(() => dhanCandles(...a), () => angelCandles(...a)));
    return { ok: true, candles: r.data, source: r.source, note: r.note };
  },
  '/depth': async u => {
    const a = argsOf(u); if (a[1] == 'IDX') a[1] = 'FUT';
    const r = await either(() => dhanDepth(...a), () => angelDepth(...a));
    if (r.source == 'dhan' && a[1] != 'FUT') recFor(...a).catch(() => {});
    const levels = Math.max(1, Math.min(200, +u.searchParams.get('levels') || 200)), d = r.data;
    return { ok: true, ...d, bids: d.bids.slice(0, levels), asks: d.asks.slice(0, levels), source: r.source, note: r.note };
  },
  '/focus': async u => {
    const a = argsOf(u);
    if (dhanOn() && dh.token) dhanInstrument(...a).then(x => watch(x.id, x.seg)).catch(() => {});
    if (dhanOn() && dh.token && (a[1] == 'CE' || a[1] == 'PE')) recFor(...a).catch(() => {});
    return { ok: true };
  },
  '/log/ev': async (u, body) => { for (const r of (body && body.rows) || []) events.push(r); events.splice(0, Math.max(0, events.length - 3000)); return { ok: true }; },
  '/report': async () => ({ ok: true, rows: events }),
  '/micro': async u => { // 9.1: per-second rows recorded from the Dhan live feed
    if (u.searchParams.get('probe')) return { ok: true, micro: 1, ready: dhanOn() && !!dh.token, recording: REC.size };
    const a = argsOf(u);
    if (a[1] != 'CE' && a[1] != 'PE') throw new Error('micro rows are for CE or PE');
    if (!dhanOn()) throw new Error('micro rows need the Dhan live feed (DHAN_ variables)');
    await dhanLogin();
    const { r } = await recFor(...a), from = +u.searchParams.get('from') || 0;
    return { ok: true, rows: r.rows.filter(x => x[0] >= from), src: 'dhan-feed', now: +istSec().toFixed(3) };
  },
  '/broker': async () => ({ ok: true, mode: 'paper', exec: 'paper', dhanReady: false, angelReady: false, positions: [], events: [], limits, day: { total: 0, entries: 0 }, killed: false, killReason: '', liveBotAllowed: false })
};
for (const p of ['/order', '/exit', '/modify', '/kill', '/bot', '/exec']) routes[p] = async () => ({ ok: false, error: NO_ORDERS });
routes['/stream'] = async () => ({ ok: false, error: '/stream is an event stream; open it with EventSource' }); // handled in the server below

const sameKey = a => { const x = Buffer.from(String(a || '')), y = Buffer.from(CFG.appKey); return x.length == y.length && crypto.timingSafeEqual(x, y); };
const server = http.createServer((req, res) => {
  const send = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); };
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, X-Trade-Key');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  if (req.method == 'OPTIONS') { res.writeHead(204); return res.end(); }
  let body = '';
  req.on('data', c => { body += c; if (body.length > 200000) req.destroy(); });
  req.on('end', async () => {
    try {
      const u = new URL(req.url, 'http://x');
      if (u.pathname == '/') return send(200, { ok: true, name: 'NiftyDojo data backend', version: VERSION });
      const h = Object.hasOwn(routes, u.pathname) ? routes[u.pathname] : null;
      if (!h) return send(404, { ok: false, error: 'This backend (' + VERSION + ') has no ' + u.pathname + ' route. Update the backend.' });
      if (u.pathname != '/health') {
        if (!CFG.appKey) return send(403, { ok: false, error: 'Set APP_KEY on the server first' });
        if (!sameKey(u.searchParams.get('key'))) return send(401, { ok: false, error: 'Wrong App key' });
      }
      if (u.pathname == '/stream') return stream(u, req, res);
      let parsed = null; if (body) try { parsed = JSON.parse(body); } catch (e) {}
      send(200, await h(u, parsed));
    } catch (e) { send(200, { ok: false, error: e.message }); }
  });
});
server.listen(CFG.port, () => {
  log('NiftyDojo data backend ' + VERSION + ' on port ' + CFG.port, '| Dhan', dhanOn() ? 'set' : 'not set', '| Angel One', angelOn() ? 'set' : 'not set');
  if (dhanOn()) dhanLogin().then(dhanMaster).catch(e => log(e.message));
});
