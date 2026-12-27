// BlastX backend 10.0 (NiftyDojo data API 1). Dhan is primary, Angel One is the backup. Node 22+, no packages.
// One backend for BlastX V6 (chart, Blast, RD, Radar tab, analyst), Sudhir Pro Desk and Index Radar.
// DATA ONLY: this file contains no order placement code. Order routes always refuse.
// Compatibility rule for later versions: never rename or remove a route, field or variable; only add.
const http = require('http'), crypto = require('crypto');
const VERSION = 'data-10.1', API = 1, E = process.env;
// 9.1 adds (nothing renamed or removed): /stream (live push of book + tape, Server-Sent Events) and /micro (per-second rows for the app's micro score).
// 9.2 adds (nothing renamed or removed): /radar/stocks, /radar/chain, /radar/deals, /radar/participants, /radar/fiidii for the Index Radar app.
// 10.0 adds (nothing renamed or removed): NIFTY 50 list built in, NIFTY 50 prices on the live feed, /radar/pulse, /analyst, /radar/live (event stream every 2 s).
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
    const m = { opt: {}, fut: {}, eq: {} }; let head = null;
    await eachPiece(CFG.url.dcsv, '\n', line => {
      const c = line.replace(/\r$/, '').split(',');
      if (!head) { head = {}; c.forEach((h, i) => head[h.trim()] = i); return; }
      const inst = c[head.SEM_INSTRUMENT_NAME];
      if (inst == 'EQUITY') { // 9.2: NSE cash stocks for the radar (symbol -> security id)
        if (c[head.SEM_EXM_EXCH_ID] == 'NSE' && (head.SEM_SERIES == null || (c[head.SEM_SERIES] || 'EQ').trim() == 'EQ')) m.eq[(c[head.SEM_TRADING_SYMBOL] || '').trim().toUpperCase()] = c[head.SEM_SMST_SECURITY_ID];
        return;
      }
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


/* ---------- 10.1: real old-day option data (Dhan expired options, /charts/rollingoption) ---------- */
const realMem = new Map();
const REAL_U = { NIFTY: { id: '13', seg: 'NSE_FNO', step: 50 }, SENSEX: { id: '51', seg: 'BSE_FNO', step: 100 } };
async function realDay(index, date, width, ec) {
  const U = REAL_U[index]; if (!U) throw Object.assign(new Error('index NIFTY ya SENSEX'), { status: 400 });
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) throw Object.assign(new Error('date YYYY-MM-DD'), { status: 400 });
  const key = [index, date, width, ec].join('|');
  if (realMem.has(key)) return realMem.get(key);
  const fp = '/tmp/realday-' + key.replace(/\|/g, '_') + '.json';
  try { const j = JSON.parse(require('fs').readFileSync(fp, 'utf8')); realMem.set(key, j); return j; } catch (e) {}
  const next = istDate(Date.parse(date + 'T12:00:00+05:30') + 864e5), K = {}, spot = new Map(); let calls = 0, fails = 0, lastErr = '';
  for (let r = -width; r <= width; r++) for (const ot of ['CALL', 'PUT']) {
    const strike = r === 0 ? 'ATM' : (r > 0 ? 'ATM+' + r : 'ATM' + r);
    try {
      calls++;
      const j = await dhan('/charts/rollingoption', { exchangeSegment: U.seg, interval: '1', securityId: +U.id, instrument: 'OPTIDX', expiryFlag: 'WEEK', expiryCode: ec, strike, drvOptionType: ot, requiredData: ['open', 'high', 'low', 'close', 'volume', 'oi', 'iv', 'strike', 'spot'], fromDate: date, toDate: next }, 'dhist', 260);
      const d = j && j.data ? (j.data.ce || j.data.pe || j.data) : null; if (!d || !d.timestamp) continue;
      const ty = ot === 'CALL' ? 'CE' : 'PE';
      d.timestamp.forEach((t, i) => {
        const tt = t < 1e12 ? t * 1000 : t; if (istDate(tt) !== date) return;
        const k = Math.round(+d.strike[i] / U.step) * U.step; if (!(k > 0)) return;
        (K[k + ty] = K[k + ty] || []).push([tt, +d.open[i], +d.high[i], +d.low[i], +d.close[i], +(d.volume || [])[i] || 0, +(d.oi || [])[i] || 0, +(d.iv || [])[i] || 0]);
        if (d.spot && d.spot[i] > 0) spot.set(tt, +d.spot[i]);
      });
    } catch (e) { fails++; lastErr = e.message || String(e); }
  }
  for (const k in K) { const m = new Map(); for (const b of K[k]) m.set(b[0], b); K[k] = [...m.values()].sort((a, b) => a[0] - b[0]); }
  const out = { ok: Object.keys(K).length > 0, real: true, index, date, step: U.step, calls, fails, err: fails ? lastErr : '', spot: [...spot.entries()].sort((a, b) => a[0] - b[0]), k: K };
  if (out.ok) { realMem.set(key, out); if (realMem.size > 12) realMem.delete(realMem.keys().next().value); try { require('fs').writeFileSync(fp, JSON.stringify(out)); } catch (e) {} }
  return out;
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
  if (buf.readUInt8(3) == 1) { // 10.0: NSE_EQ (NIFTY 50 radar). Quote (4) and full (8) packets share ltp/atp/volume offsets
    const id = String(buf.readUInt32LE(4)), o = eqT.get(id) || {};
    if ((code == 4 || code == 8) && buf.length >= 26) { o.ltp = +buf.readFloatLE(8).toFixed(2); o.atp = +buf.readFloatLE(18).toFixed(2); o.vol = buf.readUInt32LE(22); o.at = Date.now(); eqT.set(id, o); }
    else if (code == 6 && buf.length >= 12) { o.prev = +buf.readFloatLE(8).toFixed(2); eqT.set(id, o); }
    return;
  }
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
  ws.onopen = () => { feed.up = true; sendSubs([...feed.subs]); const e = [...eqSubs]; for (let i = 0; i < e.length; i += 90) sendSubs(e.slice(i, i + 90)); };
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

/* ---------- 9.2 radar (Index Radar app): heavyweight stocks, NSE deals, participant OI, chain recorder ---------- */
// Only adds. Nothing above is renamed or removed. All of it is data reading; no orders.
const RAD = { chain: { day: '', NIFTY: [], SENSEX: [] }, part: new Map(), hist: new Map(), histDay: '' };
const SYM_OK = s => /^[A-Z0-9&-]{1,20}$/.test(s);
const NSE_WWW = E.NSE_WWW || 'https://www.nseindia.com', NSE_ARCH = E.NSE_ARCH || 'https://nsearchives.nseindia.com'; // overridable only for tests
const NSE_UA = 'Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36';
const nseJar = { cookie: '', at: 0 };
async function nseCookie(force) {
  if (!force && nseJar.cookie && Date.now() - nseJar.at < 240000) return nseJar.cookie;
  const r = await fetch(NSE_WWW + '/', { headers: { 'User-Agent': NSE_UA, Accept: 'text/html', 'Accept-Language': 'en-IN,en;q=0.9' }, signal: AbortSignal.timeout(15000) });
  const list = typeof r.headers.getSetCookie == 'function' ? r.headers.getSetCookie() : [r.headers.get('set-cookie') || ''];
  nseJar.cookie = list.map(c => c.split(';')[0]).filter(Boolean).join('; '); nseJar.at = Date.now();
  return nseJar.cookie;
}
async function nseText(url, api) { // archives need only browser headers; www.nseindia.com/api needs the site cookie first
  const h = { 'User-Agent': NSE_UA, Accept: api ? 'application/json' : 'text/csv,*/*', 'Accept-Language': 'en-IN,en;q=0.9', Referer: 'https://www.nseindia.com/' };
  if (api) h.Cookie = await nseCookie();
  let r = await fetch(url, { headers: h, signal: AbortSignal.timeout(20000) });
  if (api && (r.status == 401 || r.status == 403)) { h.Cookie = await nseCookie(true); r = await fetch(url, { headers: h, signal: AbortSignal.timeout(20000) }); }
  if (!r.ok) throw Object.assign(new Error('NSE HTTP ' + r.status), { status: r.status });
  return r.text();
}
function csvRows(text) { // small CSV reader: quotes, commas inside quotes, CRLF
  const out = []; let row = [], cell = '', q = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (q) { if (ch == '"') { if (text[i + 1] == '"') { cell += '"'; i++; } else q = false; } else cell += ch; continue; }
    if (ch == '"') q = true; else if (ch == ',') { row.push(cell.trim()); cell = ''; }
    else if (ch == '\n') { row.push(cell.trim()); out.push(row); row = []; cell = ''; } else if (ch != '\r') cell += ch;
  }
  if (cell || row.length) { row.push(cell.trim()); out.push(row); }
  return out.filter(r => r.some(c => c));
}
const ymd = d => d.toISOString().slice(0, 10);
const istNow = () => new Date(Date.now() + 19800000);
/* heavyweight stocks: quote + 20-session median volume */
async function eqIds(syms) {
  const m = await dhanMaster(), ids = {};
  for (const s of syms) if (m.eq && m.eq[s]) ids[s] = m.eq[s];
  return ids;
}
async function eqHistory(sym, id) { // last 20 finished sessions, cached for the day
  if (RAD.histDay != istDate()) { RAD.hist.clear(); RAD.histDay = istDate(); }
  if (RAD.hist.has(sym)) return RAD.hist.get(sym);
  const p = (async () => {
    const to = ymd(istNow()), from = ymd(new Date(Date.now() + 19800000 - 45 * 864e5));
    const j = await dhan('/charts/historical', { securityId: String(id), exchangeSegment: 'NSE_EQ', instrument: 'EQUITY', expiryCode: 0, oi: false, fromDate: from, toDate: to }, 'dhist', 250);
    const today = istDate(), days = [];
    (j.timestamp || []).forEach((t, i) => { const d = istDate(t * 1000); if (d < today) days.push([d, num((j.volume || [])[i]), num((j.close || [])[i])]); });
    const last = days.slice(-20), v = last.map(x => x[1]).sort((a, b) => a - b);
    const med = v.length ? (v.length % 2 ? v[(v.length - 1) / 2] : (v[v.length / 2 - 1] + v[v.length / 2]) / 2) : 0;
    return { med, days: last };
  })();
  RAD.hist.set(sym, p); p.catch(() => RAD.hist.delete(sym));
  return p;
}
async function radarStocks(syms) {
  if (!dhanOn()) throw new Error('Heavyweight stocks need the Dhan variables on the server');
  const ids = await eqIds(syms), list = Object.values(ids).map(Number);
  if (!list.length) throw new Error('None of these symbols were found in the Dhan instrument list');
  const q = await cached('rq' + list.join(), 4000, async () => (await dhan('/marketfeed/quote', { NSE_EQ: list }, 'dquote', 1100)).data || {});
  const eq = q.NSE_EQ || {}, idx = await dhanIndexQuotes().catch(() => ({})), rows = [];
  for (const s of syms) {
    const id = ids[s]; if (!id) { rows.push({ sym: s, missing: true }); continue; }
    const o = eq[id] || {}, ohlc = o.ohlc || {}, h = await eqHistory(s, id).catch(() => ({ med: 0, days: [] }));
    const ltp = num(o.last_price), prev = num(ohlc.close);
    rows.push({ sym: s, ltp, prev, open: num(ohlc.open), high: num(ohlc.high), low: num(ohlc.low), vol: num(o.volume), atp: num(o.average_price), med20: h.med, days: h.days });
  }
  const ix = k => { const o = idx[INDEX[k].id] || {}; return { ltp: num(o.last_price), prev: num((o.ohlc || {}).close) }; };
  return { rows, index: { NIFTY: ix('NIFTY'), SENSEX: ix('SENSEX') }, at: Date.now() };
}
/* NSE bulk and block deals */
function dealsFromCsv(text, kind) {
  const rows = csvRows(text); if (!rows.length) return [];
  const H = rows[0].map(h => h.toLowerCase()), col = (...w) => H.findIndex(h => w.some(x => h.includes(x)));
  const c = { d: col('date'), s: col('symbol'), n: col('security name', 'name'), cl: col('client'), bs: col('buy'), q: col('quantity'), p: col('price') };
  if (c.s < 0 || c.cl < 0 || c.q < 0) return [];
  return rows.slice(1).map(r => ({ date: r[c.d] || '', sym: (r[c.s] || '').toUpperCase(), name: r[c.n] || '', client: r[c.cl] || '', side: /^s/i.test(r[c.bs] || '') ? 'S' : 'B',
    qty: num(String(r[c.q]).replace(/,/g, '')), price: num(String(r[c.p]).replace(/,/g, '')), kind })).filter(x => x.sym && x.qty > 0);
}
function dealsFromApi(j) {
  const m = (a, kind) => (a || []).map(x => ({ date: x.date || '', sym: String(x.symbol || '').toUpperCase(), name: x.name || '', client: x.clientName || '', side: /^s/i.test(x.buySell || '') ? 'S' : 'B', qty: num(x.qty), price: num(x.watp), kind })).filter(x => x.sym && x.qty > 0);
  return m(j.BULK_DEALS_DATA, 'bulk').concat(m(j.BLOCK_DEALS_DATA, 'block'));
}
async function radarDeals() {
  return cached('rdeals', 600000, async () => {
    const errs = [];
    try {
      const [b, k] = await Promise.all([nseText(NSE_ARCH + '/content/equities/bulk.csv'), nseText(NSE_ARCH + '/content/equities/block.csv')]);
      const rows = dealsFromCsv(b, 'bulk').concat(dealsFromCsv(k, 'block'));
      if (rows.length || /symbol/i.test(b)) return { rows, src: 'nse-archives' };
    } catch (e) { errs.push('archives: ' + e.message); }
    try { const j = JSON.parse(await nseText(NSE_WWW + '/api/snapshot-capital-market-largedeal', true)); return { rows: dealsFromApi(j), src: 'nse-api' }; }
    catch (e) { errs.push('api: ' + e.message); }
    throw new Error('NSE did not give the deals file (' + errs.join('; ') + '). NSE often blocks cloud servers; import the CSV in the app instead.');
  });
}
/* NSE participant-wise F&O open interest (FII, DII, Pro, Client) */
const ddmmyyyy = d => d.slice(8, 10) + d.slice(5, 7) + d.slice(0, 4);
function partFromCsv(text) {
  const rows = csvRows(text.replace(/\t/g, '')), hi = rows.findIndex(r => /client type/i.test(r[0] || ''));
  if (hi < 0) return null;
  const H = rows[hi].map(h => h.toLowerCase().replace(/\s+/g, ' ')), out = {};
  for (const r of rows.slice(hi + 1)) {
    const who = (r[0] || '').trim().toUpperCase(); if (!who) continue;
    const o = {}; H.forEach((h, i) => { if (i) o[h] = num(String(r[i]).replace(/,/g, '')); }); out[who] = o;
  }
  return out;
}
async function partFor(d) {
  if (RAD.part.has(d)) return RAD.part.get(d);
  const p = nseText(NSE_ARCH + '/content/nsccl/fao_participant_oi_' + ddmmyyyy(d) + '.csv').then(partFromCsv);
  RAD.part.set(d, p); p.then(v => { if (!v) RAD.part.delete(d); }, () => RAD.part.delete(d));
  if (RAD.part.size > 40) RAD.part.delete(RAD.part.keys().next().value);
  return p;
}
async function radarParticipants() {
  return cached('rpart', 900000, async () => {
    const got = [], errs = []; let d = istNow();
    for (let i = 0; i < 12 && got.length < 2; i++, d = new Date(d - 864e5)) {
      const day = ymd(d), wd = d.getUTCDay(); if (wd == 0 || wd == 6) continue;
      try { const v = await partFor(day); if (v) got.push({ date: day, rows: v }); } catch (e) { if (e.status != 404) errs.push(day + ' ' + e.message); }
    }
    if (!got.length) throw new Error('NSE participant OI file not reachable' + (errs.length ? ' (' + errs[0] + ')' : '') + '. Import the CSV in the app instead.');
    return { days: got, src: 'nse-archives' };
  });
}
async function radarFiiDii() {
  return cached('rfii', 900000, async () => ({ rows: JSON.parse(await nseText(NSE_WWW + '/api/fiidiiTradeReact', true)), src: 'nse-api' }));
}
/* option chain recorder: one sample a minute in market hours, so the app sees volume and OI per strike since the open */
async function chainSample() {
  const n = istNow(), wd = n.getUTCDay(), hm = n.toISOString().slice(11, 16);
  if (wd == 0 || wd == 6 || hm < '09:15' || hm > '15:31' || !dhanOn() || !dh.token) return;
  const day = istDate(); if (RAD.chain.day != day) RAD.chain = { day, NIFTY: [], SENSEX: [] };
  for (const index of ['NIFTY', 'SENSEX']) {
    try {
      const s = await dhanState(index, ''), I = INDEX[index], atm = Math.round(s.spot / I.step) * I.step, L = RAD.chain[index];
      const g = o => o ? [o.ltp, o.vol, o.oi, o.iv] : [0, 0, 0, 0];
      const smp = { t: hm, spot: +s.spot.toFixed(2), expiry: s.expiry, rows: s.rows.filter(r => Math.abs(r.k - atm) <= 15 * I.step).map(r => [r.k].concat(g(r.CE), g(r.PE))) };
      if (L.length && L[L.length - 1].t == hm) L[L.length - 1] = smp; else L.push(smp);
    } catch (e) {}
  }
}
setInterval(() => chainSample().catch(() => {}), 60000);


/* ---------- 10.0: NIFTY 50 radar on the live feed + analyst engine (BlastX V6) ---------- */
// Only adds. Nothing above is renamed or removed. Still data reading only; no orders.
const N50 = [ // NIFTY 50, approx index weight % (late 2026). The app can send its own list with syms=...
  ['HDFCBANK', 13.0], ['ICICIBANK', 9.0], ['RELIANCE', 8.5], ['INFY', 4.9], ['BHARTIARTL', 4.7], ['LT', 4.0], ['ITC', 3.4], ['SBIN', 3.2], ['AXISBANK', 3.0], ['TCS', 2.9],
  ['KOTAKBANK', 2.7], ['M&M', 2.6], ['BAJFINANCE', 2.3], ['HINDUNILVR', 1.9], ['SUNPHARMA', 1.6], ['HCLTECH', 1.6], ['MARUTI', 1.6], ['ETERNAL', 1.5], ['NTPC', 1.4], ['TITAN', 1.3],
  ['BEL', 1.3], ['ULTRACEMCO', 1.2], ['TATASTEEL', 1.2], ['POWERGRID', 1.1], ['BAJAJFINSV', 1.0], ['INDIGO', 1.0], ['ASIANPAINT', 0.9], ['ADANIPORTS', 0.9], ['JSWSTEEL', 0.9], ['GRASIM', 0.9],
  ['TRENT', 0.9], ['HINDALCO', 0.9], ['ONGC', 0.8], ['TMPV', 0.8], ['TECHM', 0.8], ['SHRIRAMFIN', 0.8], ['JIOFIN', 0.8], ['BAJAJ-AUTO', 0.8], ['COALINDIA', 0.7], ['CIPLA', 0.7],
  ['NESTLEIND', 0.7], ['SBILIFE', 0.7], ['HDFCLIFE', 0.7], ['EICHERMOT', 0.7], ['DRREDDY', 0.6], ['APOLLOHOSP', 0.6], ['TATACONSUM', 0.6], ['WIPRO', 0.6], ['MAXHEALTH', 0.6], ['ADANIENT', 0.5]];
const N50W = Object.fromEntries(N50);
const eqT = new Map(), eqSubs = new Map(); // NSE cash ticks from the same Dhan feed (kept apart from option ticks)
function watchEq(ids) { const add = []; for (const id of ids) if (!eqSubs.has(id)) { eqSubs.set(id, 'NSE_EQ'); add.push([id, 'NSE_EQ']); } for (let i = 0; i < add.length; i += 90) sendSubs(add.slice(i, i + 90)); openFeed(); }
const SH = new Map(), IXH = []; // per stock [t, ltp] every 15 s for 25 min, and NIFTY
function hAgo(h, ms) { const t = Date.now() - ms; let best = null; for (const x of h) { if (x[0] <= t) best = x; else break; } return best || (h.length && Date.now() - h[0][0] > ms * .6 ? h[0] : null); }
let hAt = 0;
function hPush(rows, spot) {
  if (Date.now() - hAt < 15000) return; hAt = Date.now(); const t = hAt;
  for (const r of rows) { if (!r.ltp) continue; const h = SH.get(r.sym) || []; h.push([t, r.ltp]); while (h.length && t - h[0][0] > 25 * 60000) h.shift(); SH.set(r.sym, h); }
  if (spot) { IXH.push([t, spot]); while (IXH.length && t - IXH[0][0] > 25 * 60000) IXH.shift(); }
}
const PROG = [9, 6.2, 5.2, 4.6, 4.2, 3.9, 3.7, 3.5, 3.4, 3.3, 3.2, 3.1, 3.1, 3.1, 3.2, 3.3, 3.4, 3.6, 3.8, 4, 4.3, 4.7, 5.3, 6.1, 8.4], PSUM = PROG.reduce((a, b) => a + b, 0);
function dayFrac(t = Date.now()) { const n = new Date(t + 19800000), m = n.getUTCHours() * 60 + n.getUTCMinutes() + n.getUTCSeconds() / 60 - 555; if (m <= 0) return .02; if (m >= 375) return 1; const b = Math.floor(m / 15); let s = 0; for (let i = 0; i < b; i++) s += PROG[i]; return Math.max(.02, (s + PROG[b] * (m - b * 15) / 15) / PSUM); }
async function stocksFast(syms) { // REST quote every 4 s at most, live feed price on top when it is fresher
  const j = await cached('sf' + syms.join(), 2500, () => radarStocks(syms));
  const ids = await eqIds(syms); if (dh.token) watchEq(Object.values(ids).map(String));
  const rows = j.rows.map(r => { const t = eqT.get(String(ids[r.sym])); return t && Date.now() - t.at < 6000 && t.ltp > 0 ? { ...r, ltp: t.ltp, vol: Math.max(r.vol, t.vol || 0), atp: t.atp || r.atp, live: 1 } : r; });
  const sp = spots.get(String(INDEX.NIFTY.id)), index = { ...j.index }; if (sp && Date.now() - sp.at < 5000) index.NIFTY = { ...index.NIFTY, ltp: sp.ltp };
  return { rows, index, at: Date.now(), feed: rows.filter(r => r.live).length };
}
function moversOf(S, wOf) {
  const ix = S.index.NIFTY || {}, spot = ix.ltp || 0, frac = dayFrac(S.at); hPush(S.rows, spot);
  const ia = hAgo(IXH, 300000), rows = S.rows.filter(r => !r.missing && r.ltp > 0).map(r => { const w = wOf(r.sym), chg = r.prev ? r.ltp / r.prev - 1 : 0, ag = hAgo(SH.get(r.sym) || [], 300000), c5 = ag && ag[1] ? r.ltp / ag[1] - 1 : null;
    return { sym: r.sym, w, ltp: r.ltp, chg: +(chg * 100).toFixed(2), push: +(w / 100 * chg * spot).toFixed(2), push5: c5 == null ? null : +(w / 100 * c5 * spot).toFixed(2), pace: r.med20 ? +(r.vol / (r.med20 * frac)).toFixed(2) : null }; });
  const sum = rows.reduce((a, r) => a + r.push, 0), has5 = rows.some(r => r.push5 != null), sum5 = has5 ? rows.reduce((a, r) => a + (r.push5 || 0), 0) : null;
  const wUp = rows.filter(r => r.chg > 0).reduce((a, r) => a + r.w, 0), wDn = rows.filter(r => r.chg < 0).reduce((a, r) => a + r.w, 0), wsum = rows.reduce((a, r) => a + r.w, 0);
  return { rows, sum: +sum.toFixed(1), sum5: sum5 == null ? null : +sum5.toFixed(1), ups: rows.filter(r => r.chg > 0).length, n: rows.length, wUp, wDn, wsum, spot, prev: ix.prev || 0, ix5: ia ? +(spot - ia[1]).toFixed(1) : null, missing: S.rows.filter(r => r.missing).map(r => r.sym) };
}
function flowOf(rows, ref, spot, step) { // option flow vs ~5 min ago: writers running, buyers in, writing, unwinding
  if (!ref) return { flow: null, oi: null };
  const atm = Math.round(spot / step) * step, R = {}; for (const x of ref.rows) R[x[0]] = x;
  let bull = 0, bear = 0, dCE = 0, dPE = 0;
  for (const r of rows) { const o = R[r.k]; if (!o || Math.abs(r.k - atm) > 5 * step) continue;
    for (const ty of ['CE', 'PE']) { const L = r[ty]; if (!L) continue; const j = ty == 'CE' ? 1 : 5, p0 = o[j], v0 = o[j + 1], oi0 = o[j + 2];
      const dv = Math.max(0, L.vol - v0), doi = L.oi - oi0, dp = p0 > 0 ? (L.ltp / p0 - 1) * 100 : 0, tag = dp > .5 ? (doi < 0 ? 'SC' : 'LB') : dp < -.5 ? (doi > 0 ? 'SW' : 'LU') : '';
      if (Math.abs(r.k - atm) <= 3 * step) { if (ty == 'CE') dCE += doi; else dPE += doi; }
      if (ty == 'CE') { if (tag == 'SC' || tag == 'LB') bull += dv; if (tag == 'SW') bear += dv * .7; } else { if (tag == 'SC' || tag == 'LB') bear += dv; if (tag == 'SW') bull += dv * .7; } } }
  return { flow: { lean: bull + bear > 0 ? (bull - bear) / (bull + bear) : 0 }, oi: { dCE, dPE } };
}
function bookOf(b) { // 200-level NIFTY future book: who is bigger, and big walls near price
  if (!b || !b.bids.length || !b.asks.length || Date.now() - Math.min(b.bidAt, b.askAt) > 8000) return null;
  const sb = b.bids.reduce((a, r) => a + r[1], 0), sa = b.asks.reduce((a, r) => a + r[1], 0), q = b.bids.concat(b.asks).map(r => r[1]).sort((x, y) => x - y), med = q[Math.floor(q.length / 2)] || 1;
  const mid = (b.bids[0][0] + b.asks[0][0]) / 2, big = a => a.filter(r => r[1] >= med * 4 && Math.abs(r[0] - mid) / mid < .004).sort((x, y) => y[1] - x[1])[0];
  const wb = big(b.bids), wa = big(b.asks);
  return { imb: (sb - sa) / Math.max(1, sb + sa), src: 'future 200 depth', walls: { bid: wb ? wb[0] : null, ask: wa ? wa[0] : null }, bidQ: sb, askQ: sa, at: Math.min(b.bidAt, b.askAt) };
}
function structOf(c) { // c: 1-minute index candles, today's only
  if (!c || c.length < 20) return null;
  const cl = c.map(x => x[4]), ema = (n) => { let e = cl[0]; const k = 2 / (n + 1); for (const v of cl) e += (v - e) * k; return e; };
  let tp = 0; for (const x of c) tp += (x[2] + x[3] + x[4]) / 3; const vwap = tp / c.length; // index has no volume: time-weighted typical price
  let tr = 0; for (let i = Math.max(1, c.length - 14); i < c.length; i++) tr += Math.max(c[i][2] - c[i][3], Math.abs(c[i][2] - c[i - 1][4]), Math.abs(c[i][3] - c[i - 1][4])); const atr = tr / Math.min(14, c.length - 1);
  const a = c.slice(-15), b = c.slice(-30, -15), hiA = Math.max(...a.map(x => x[2])), loA = Math.min(...a.map(x => x[3])), hiB = b.length ? Math.max(...b.map(x => x[2])) : hiA, loB = b.length ? Math.min(...b.map(x => x[3])) : loA;
  const r30 = Math.max(...c.slice(-30).map(x => x[2])) - Math.min(...c.slice(-30).map(x => x[3]));
  return { vwap: +vwap.toFixed(2), emaF: +ema(9).toFixed(2), emaS: +ema(21).toFixed(2), hh: hiA > hiB && loA > loB, ll: hiA < hiB && loA < loB, atr: +atr.toFixed(2), range: r30 < atr * 6 };
}
function fiiOf(days) { // same rules as the app's FII tab
  if (!days || !days.length) return null;
  const g = (o, k) => { if (!o) return 0; const f = Object.keys(o).find(x => x.replace(/\s+/g, ' ').trim() == k); return f ? +o[f] || 0 : 0; };
  const c = rows => { const o = rows.FII; if (!o) return null; const fl = g(o, 'future index long'), fs = g(o, 'future index short'); return { fut: fl - fs, lp: fl + fs ? fl / (fl + fs) * 100 : 0, call: g(o, 'option index call long') - g(o, 'option index call short'), put: g(o, 'option index put long') - g(o, 'option index put short') }; };
  const f = c(days[0].rows), fb = days[1] ? c(days[1].rows) : null; if (!f) return null; let s = 0;
  if (fb) { const dF = f.fut - fb.fut, dL = f.lp - fb.lp, dC = f.call - fb.call, dP = f.put - fb.put; if (Math.abs(dF) > 2000) s += Math.sign(dF); if (Math.abs(dL) >= .5) s += Math.sign(dL); if (Math.abs(dC) > 5000) s += Math.sign(dC); if (Math.abs(dP) > 5000) s -= Math.sign(dP); }
  return { score: s, label: s >= 2 ? 'CE lean' : s <= -2 ? 'PE lean' : 'Neutral', longPct: +f.lp.toFixed(1), date: days[0].date };
}
function dealsOf(rows, set) { // NIFTY 50 bulk/block net value, churn (same party both sides) removed
  if (!rows) return null; const by = {};
  for (const d of rows) { if (!set.has(d.sym)) continue; const p = (by[d.sym + '|' + d.client] = by[d.sym + '|' + d.client] || { b: 0, s: 0 }); if (d.side == 'B') p.b += d.qty * d.price; else p.s += d.qty * d.price; }
  let net = 0; for (const k in by) { const p = by[k]; if (p.b > 0 && p.s > 0) continue; net += p.b - p.s; } return { net };
}
const bgv = new Map(); const bg = (key, ttl, fn) => { cached(key, ttl, fn).then(v => bgv.set(key, v), () => {}); return bgv.get(key) || null; }; // never waits: EOD files load in the background
async function buildPulse(symsIn) {
  const t0 = Date.now(), errs = {}, ages = {}, syms = symsIn && symsIn.length ? symsIn : N50.map(x => x[0]), set = new Set(syms), wOf = s => N50W[s] || 0;
  let S = null, M = null, st = null, ref = null, book = null, bars = null;
  await Promise.all([
    stocksFast(syms).then(v => { S = v; }, e => { errs.stocks = e.message; }),
    dhanState('NIFTY', '').then(v => { st = v; }, e => { errs.chain = e.message; }),
    cached('n50c', 20000, () => dhanCandles('NIFTY', 'IDX')).then(c => { const d = istDate(); bars = c.filter(x => istDate((x[0] < 1e12 ? x[0] * 1000 : x[0])) == d); }, e => { errs.bars = e.message; })]);
  if (S) { M = moversOf(S, wOf); ages.stocks = +((Date.now() - S.at) / 1000).toFixed(1); }
  if (dhanOn() && dh.token) { try { const x = await dhanInstrument('NIFTY', 'FUT'); book = bookOf(watch(x.id, x.seg)); if (book) ages.book = +((Date.now() - book.at) / 1000).toFixed(1); } catch (e) { errs.book = e.message; } }
  const spot = (st && st.spot) || (M && M.spot) || 0, step = INDEX.NIFTY.step;
  if (RAD.chain.day == istDate()) { const L = RAD.chain.NIFTY, hm = new Date(Date.now() + 19800000 - 300000).toISOString().slice(11, 16); for (const s of L) if (s.t <= hm) ref = s; if (!ref && L.length > 1) ref = L[0]; }
  const fl = st ? flowOf(st.rows, ref, spot, step) : { flow: null, oi: null }; if (st) ages.chain = 0;
  const part = bg('rpart', 900000, radarParticipants), fd = bg('rfii', 900000, radarFiiDii), dl = bg('rdeals', 600000, radarDeals);
  let cash = null; try { const rows = fd && fd.rows || []; const v = w => { const r = rows.find(x => new RegExp(w, 'i').test(x.category || '')); return r ? num(String(r.netValue).replace(/,/g, '')) : NaN; }; if (rows.length) cash = { fii: v('FII'), dii: v('DII') }; } catch (e) {}
  const sc = structOf(bars); if (sc) ages.bars = 0;
  const read = BXA.read({ spot, step, movers: M, flow: fl.flow, oi: fl.oi, big: book, struct: sc, fii: part ? fiiOf(part.days) : null, cash, deals: dl ? dealsOf(dl.rows, set) : null, ages });
  let pk = null; if (st) { const dte = Math.max(.3, (Date.parse(st.expiry + 'T15:30:00+05:30') - Date.now()) / 864e5); pk = BXA.pick(st.rows, { side: read.lean, spot, step, lo: 10, hi: 150, tYears: dte / 365, atr: sc && sc.atr }); }
  const g = o => o ? [o.ltp, o.vol, o.oi, o.iv] : [0, 0, 0, 0], atm = Math.round(spot / step) * step;
  return { ok: true, version: VERSION, at: Date.now(), ms: Date.now() - t0, index: 'NIFTY', spot, prev: st ? st.prev : M ? M.prev : 0, expiry: st ? st.expiry : '', read, pick: pk,
    movers: M ? { sum: M.sum, sum5: M.sum5, ups: M.ups, n: M.n, wUp: M.wUp, wDn: M.wDn, wsum: M.wsum, ix5: M.ix5, missing: M.missing, rows: M.rows } : null, feed: S ? S.feed : 0,
    chainNow: st ? { t: new Date(Date.now() + 19800000).toISOString().slice(11, 16), spot, expiry: st.expiry, rows: st.rows.filter(r => Math.abs(r.k - atm) <= 15 * step).map(r => [r.k].concat(g(r.CE), g(r.PE))) } : null,
    book, struct: sc, errs, ages };
}
const lives = new Set();
function liveStream(u, req, res) { // Server-Sent Events: the pulse every 2 s (market hours) so the app's analyst stays current without polling
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
  const syms = [...new Set((u.searchParams.get('syms') || '').toUpperCase().split(',').map(s => s.trim()).filter(SYM_OK))].slice(0, 60);
  const s = { res, syms, busy: false }; lives.add(s);
  const tick = async () => { if (s.busy) return; s.busy = true; try { const p = await cached('pulse' + syms.join(), 1800, () => buildPulse(syms)); res.write('data: ' + JSON.stringify(p) + '\n\n'); } catch (e) { res.write('data: ' + JSON.stringify({ ok: false, error: e.message }) + '\n\n'); } s.busy = false; };
  tick(); const iv = setInterval(tick, 2000); req.on('close', () => { clearInterval(iv); lives.delete(s); });
}
setInterval(() => { for (const s of lives) try { s.res.write(': keep-alive\n\n'); } catch (e) {} }, 15000).unref();
async function prewarm() { // 20-session volume history of the 50 stocks, once a day, paced on the Dhan history lane
  try { if (!dhanOn()) return; await dhanLogin(); const ids = await eqIds(N50.map(x => x[0])); for (const [s, id] of Object.entries(ids)) await eqHistory(s, id).catch(() => {}); log('NIFTY 50 history ready:', Object.keys(ids).length, 'stocks'); } catch (e) { log('prewarm', e.message); }
}
setInterval(() => { const hm = new Date(Date.now() + 19800000).toISOString().slice(11, 16); if (hm == '08:50') prewarm(); }, 60000).unref();

/* analyst engine, shared with the BlastX app (same code) */
/* BlastX V6 analyst engine (shared by the app and the backend, same code).
   Rule-based, no cloud AI: joins intraday flow (NIFTY 50 push, breadth, option flow, OI build, order book / big hands, structure)
   with end-of-day context (FII/DII index OI, FII/DII cash, NIFTY 50 bulk/block deals) into one read and picks the strike with the best target room.
   Pure functions: no DOM, no network. One call takes well under a millisecond. */
var BXA=(function(){
var cl=function(v,a,b){return v<a?a:v>b?b:v};
var W={push:18,breadth:8,flow:18,oi:10,big:16,struct:16,fii:7,cash:3,deals:4};
var NAME={push:'NIFTY 50 push',breadth:'Breadth',flow:'Option flow',oi:'OI build',big:'Big hands (book)',struct:'Structure',fii:'FII OI (EOD)',cash:'FII/DII cash (EOD)',deals:'Bulk/block (EOD)'};
function sg(v,d){d=d==null?1:d;return(v>0?'+':'')+(+v).toFixed(d)}
/* I: {spot, step, movers:{sum,sum5,ups,n,wUp,wDn,wsum}, flow:{lean}, oi:{dCE,dPE}, big:{imb,src,walls:{bid,ask}}, struct:{vwap,emaF,emaS,hh,ll,atr,range}, fii:{score,label}, cash:{fii,dii}, deals:{net}, ages:{...} } */
function read(I){I=I||{};var P=[],step=I.step||50;
  var add=function(k,v,txt,age){if(v==null||!isFinite(v))return;P.push({k:k,name:NAME[k],w:W[k],v:cl(v,-1,1),txt:txt,age:age==null?null:age})};
  var M=I.movers;if(M&&isFinite(M.sum)){var unit=step*.24,p5=M.sum5!=null?M.sum5:null;add('push',(p5!=null?p5*.65:0)/unit+M.sum/(unit*5)*.35,'Top stocks push '+sg(M.sum,1)+' pts aaj'+(p5!=null?', '+sg(p5,1)+' pts pichhle 5 min':''),I.ages&&I.ages.stocks)}
  if(M&&M.wsum>0&&M.wUp!=null)add('breadth',(M.wUp-M.wDn)/M.wsum*1.6,M.ups+'/'+M.n+' stocks hare (weight '+Math.round(M.wUp/M.wsum*100)+'% upar)',I.ages&&I.ages.stocks);
  var F=I.flow;if(F&&isFinite(F.lean))add('flow',F.lean*1.3,F.lean>.15?'Calls me kharid / puts me writing':F.lean<-.15?'Puts me kharid / calls me writing':'Calls aur puts barabar',I.ages&&I.ages.chain);
  var O=I.oi;if(O&&(O.dCE||O.dPE)){var t=Math.abs(O.dCE)+Math.abs(O.dPE);add('oi',t?(O.dPE-O.dCE)/t:0,'ATM ke paas OI: PE '+sg(O.dPE/1000,0)+'k, CE '+sg(O.dCE/1000,0)+'k ('+(O.dPE>O.dCE?'put writing = support':'call writing = upar rukawat')+')',I.ages&&I.ages.chain)}
  var G=I.big;if(G&&isFinite(G.imb))add('big',G.imb*1.5,(G.imb>.12?'Bade buyers aage':G.imb<-.12?'Bade sellers aage':'Book barabar')+' ('+(G.src||'book')+(G.walls&&(G.walls.bid||G.walls.ask)?', wall '+(G.walls.bid?'bid '+G.walls.bid:'')+(G.walls.ask?' ask '+G.walls.ask:''):'')+')',I.ages&&I.ages.book);
  var S=I.struct;if(S&&S.vwap&&I.spot){var a=Math.max(S.atr||step*.4,1),v1=cl((I.spot-S.vwap)/(a*2),-1,1),v2=S.emaF&&S.emaS?cl((S.emaF-S.emaS)/(a*.8),-1,1):0,v3=S.hh?.6:S.ll?-.6:0;
    add('struct',v1*.45+v2*.35+v3*.2,'Index VWAP se '+sg(I.spot-S.vwap,1)+' pts, EMA '+(S.emaF>S.emaS?'upar':'neeche')+(S.hh?', higher high':S.ll?', lower low':'')+(S.range?' · range market':''),I.ages&&I.ages.bars)}
  var Fi=I.fii;if(Fi&&isFinite(Fi.score))add('fii',Fi.score/3,Fi.label+' (score '+sg(Fi.score,0)+')',null);
  var Ca=I.cash;if(Ca&&(isFinite(Ca.fii)||isFinite(Ca.dii))){var net=(Ca.fii||0)+(Ca.dii||0)*.5;add('cash',net/3000,'FII '+sg(Ca.fii||0,0)+' Cr, DII '+sg(Ca.dii||0,0)+' Cr',null)}
  var D=I.deals;if(D&&isFinite(D.net)&&D.net)add('deals',D.net/5e9,'NIFTY 50 deals net '+(D.net>=0?'+':'-')+'₹'+(Math.abs(D.net)/1e7).toFixed(0)+' Cr',null);
  var tw=0,s=0,all=0;for(var k in W)all+=W[k];for(var i=0;i<P.length;i++){tw+=P[i].w;s+=P[i].v*P[i].w}
  var score=tw?s/tw*100:0,cov=tw/all,intra=P.filter(function(p){return p.age!==null}).reduce(function(a,p){return a+p.w},0);
  var agree=P.filter(function(p){return Math.abs(p.v)>.15&&Math.sign(p.v)===Math.sign(score)}).length,against=P.filter(function(p){return Math.abs(p.v)>.15&&Math.sign(p.v)===-Math.sign(score)}).length;
  var range=S&&S.range,need=range?45:30,lean=score>=need?'CE':score<=-need?'PE':'WAIT';
  var conf=Math.round(cl(Math.abs(score)*(.55+.45*cov)*(1+.04*(agree-against)),0,99));
  var why=P.slice().sort(function(a,b){return Math.abs(b.v*b.w)-Math.abs(a.v*a.w)}).slice(0,3).map(function(p){return p.name+': '+p.txt});
  var line=lean==='WAIT'?(range?'Range market, breakout ka intezaar':'Dono taraf barabar, ruko'):(lean==='CE'?'CE side':'PE side')+' · '+agree+' saath, '+against+' ulta';
  return{score:Math.round(score),lean:lean,conf:conf,cov:Math.round(cov*100),intraW:intra,parts:P,why:why,line:line,range:!!range}}
/* normal CDF */
function N(x){var t=1/(1+.2316419*Math.abs(x)),d=.3989423*Math.exp(-x*x/2),p=d*t*(.3193815+t*(-.3565638+t*(1.781478+t*(-1.821256+t*1.330274))));return x>0?1-p:p}
/* chain rows: [{k,CE:{ltp,vol,oi,iv},PE:{...}}]; opt: {side,spot,step,lo,hi,tYears,slPct,atr} */
function walls(rows,spot){var ce=null,pe=null;for(var i=0;i<rows.length;i++){var r=rows[i];if(r.k>spot&&r.CE&&(!ce||r.CE.oi>ce.oi))ce={k:r.k,oi:r.CE.oi};if(r.k<spot&&r.PE&&(!pe||r.PE.oi>pe.oi))pe={k:r.k,oi:r.PE.oi}}return{ce:ce&&ce.oi>0?ce.k:null,pe:pe&&pe.oi>0?pe.k:null}}
function pick(rows,o){if(!rows||!rows.length||!o||!o.side||o.side==='WAIT')return null;var side=o.side,spot=o.spot,step=o.step||50,wl=walls(rows,spot);
  var wall=side==='CE'?wl.ce:wl.pe,room=wall?Math.abs(wall-spot):step*4;var atr=o.atr||step*.6,move=cl(Math.min(room*.85,atr*3),step*.4,step*5);
  var vols=rows.map(function(r){return r[side]&&r[side].vol||0}).filter(function(v){return v>0}).sort(function(a,b){return a-b}),med=vols.length?vols[Math.floor(vols.length/2)]:0,T=Math.max(o.tYears||2/365,.4/365),out=[];
  for(var i=0;i<rows.length;i++){var r=rows[i],L=r[side];if(!L||!(L.ltp>0))continue;var otm=side==='CE'?(r.k-spot)/step:(spot-r.k)/step;if(otm<-2||otm>8)continue;if(L.ltp<(o.lo||5)||L.ltp>(o.hi||200))continue;if(med&&L.vol<med*.2)continue;
    var iv=(L.iv>1?L.iv/100:L.iv)||.13,d1=(Math.log(spot/r.k)+iv*iv/2*T)/(iv*Math.sqrt(T)),delta=side==='CE'?N(d1):1-N(d1),gamma=Math.exp(-d1*d1/2)/2.5066/(spot*iv*Math.sqrt(T));
    var gain=delta*move+.5*gamma*move*move,risk=L.ltp*(o.slPct||.25),rr=gain/Math.max(.05,risk),pct=gain/L.ltp;
    out.push({k:r.k,ty:side,ltp:L.ltp,delta:+delta.toFixed(2),gain:+gain.toFixed(1),rr:+rr.toFixed(2),pct:Math.round(pct*100),vol:L.vol,oi:L.oi,room:Math.round(room),wall:wall})}
  out.sort(function(a,b){return b.rr-a.rr});return{best:out[0]||null,top:out.slice(0,3),wall:wall,room:Math.round(room),move:Math.round(move),walls:wl}}
/* judge one entry (blast / RD card) against the read */
function judge(c,R,minS){if(!R||!c)return null;minS=minS||35;var side=c.ty,s=R.score,need=side==='CE'?s:-s;
  var v=Math.abs(s)<minS?'neutral':need>0?'with':'against';return{v:v,score:s,lean:R.lean,conf:R.conf,txt:v==='with'?'Radar saath ('+R.lean+' '+R.conf+'%)':v==='against'?'Radar ulta ('+R.lean+' '+R.conf+'%)':'Radar neutral ('+(s>0?'+':'')+s+')'}}
return{read:read,pick:pick,walls:walls,judge:judge,W:W,NAME:NAME}})();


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
    stream: true, micro: true, streams: streams.size, recording: REC.size, radar: true,
    pulse: true, analyst: true, n50: N50.length, eqFeed: [...eqT.values()].filter(t => Date.now() - t.at < 10000).length, lives: lives.size }),
  '/state': async u => {
    const [index] = argsOf(u), wanted = u.searchParams.get('expiry') || '';
    const r = await either(() => dhanState(index, wanted), () => angelState(index, wanted));
    return { ok: true, api: API, index, lot: INDEX[index].lot, ...r.data, atr: 0, source: r.source, note: r.note, ticks: feed.up && Date.now() - feed.at < 5000,
      broker: { mode: 'paper', killed: false, limits, day: { total: 0, entries: 0 } } };
  },
  '/realday': async u => {
    if (!dhanOn()) return { ok: false, error: 'Dhan login set nahi (asli purana data sirf Dhan se)' };
    const q = u.searchParams, w = Math.max(1, Math.min(10, +q.get('w') || 10)), ec = Math.max(0, Math.min(3, q.get('ec') == null ? 1 : +q.get('ec')));
    return await realDay((q.get('index') || 'NIFTY').toUpperCase(), q.get('date') || '', w, ec);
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
routes['/radar/stocks'] = async u => { // 9.2 (10.0: no syms = NIFTY 50, up to 60 symbols, live feed prices)
  let syms = [...new Set((u.searchParams.get('syms') || '').toUpperCase().split(',').map(s => s.trim()).filter(SYM_OK))].slice(0, 60);
  if (!syms.length) syms = N50.map(x => x[0]);
  return { ok: true, ...(await stocksFast(syms)), weights: N50W };
};
routes['/radar/pulse'] = async u => { // 10.0: stocks + chain + book + structure + EOD context + analyst read, one call
  const syms = [...new Set((u.searchParams.get('syms') || '').toUpperCase().split(',').map(s => s.trim()).filter(SYM_OK))].slice(0, 60);
  return cached('pulse' + syms.join(), 1800, () => buildPulse(syms));
};
routes['/analyst'] = async u => { const p = await routes['/radar/pulse'](u); return { ok: true, at: p.at, ms: p.ms, spot: p.spot, read: p.read, pick: p.pick, ages: p.ages, errs: p.errs }; }; // 10.0
routes['/radar/live'] = async () => ({ ok: false, error: '/radar/live is an event stream; open it with EventSource' }); // 10.0, handled below
routes['/radar/n50'] = async () => ({ ok: true, list: N50 }); // 10.0
routes['/radar/chain'] = async u => { // 9.2: per-minute chain samples recorded on the server since the open
  const [index] = argsOf(u), from = u.searchParams.get('from') || '';
  const L = RAD.chain.day == istDate() ? RAD.chain[index] : [];
  return { ok: true, index, day: RAD.chain.day, step: INDEX[index].step, cols: 'k,ceLtp,ceVol,ceOi,ceIv,peLtp,peVol,peOi,peIv', samples: L.filter(x => x.t > from), recording: dhanOn() && !!dh.token };
};
routes['/radar/deals'] = async () => ({ ok: true, ...(await radarDeals()) }); // 9.2
routes['/radar/participants'] = async () => ({ ok: true, ...(await radarParticipants()) }); // 9.2
routes['/radar/fiidii'] = async () => ({ ok: true, ...(await radarFiiDii()) }); // 9.2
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
      if (u.pathname == '/') return send(200, { ok: true, name: 'BlastX backend (NiftyDojo data API)', version: VERSION });
      const h = Object.hasOwn(routes, u.pathname) ? routes[u.pathname] : null;
      if (!h) return send(404, { ok: false, error: 'This backend (' + VERSION + ') has no ' + u.pathname + ' route. Update the backend.' });
      if (u.pathname != '/health') {
        if (!CFG.appKey) return send(403, { ok: false, error: 'Set APP_KEY on the server first' });
        if (!sameKey(u.searchParams.get('key'))) return send(401, { ok: false, error: 'Wrong App key' });
      }
      if (u.pathname == '/stream') return stream(u, req, res);
      if (u.pathname == '/radar/live') return liveStream(u, req, res);
      let parsed = null; if (body) try { parsed = JSON.parse(body); } catch (e) {}
      send(200, await h(u, parsed));
    } catch (e) { send(200, { ok: false, error: e.message }); }
  });
});
server.listen(CFG.port, () => {
  log('BlastX backend ' + VERSION + ' on port ' + CFG.port, '| Dhan', dhanOn() ? 'set' : 'not set', '| Angel One', angelOn() ? 'set' : 'not set');
  if (dhanOn()) dhanLogin().then(dhanMaster).then(prewarm).catch(e => log(e.message));
});
