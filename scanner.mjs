// Scanner server: dijalankan GitHub Actions tiap 15 menit.
// Memakai logika analisis yang sama dengan index.html (diambil dari blok CORE), mencatat sinyal baru,
// lalu menyelesaikan sinyal yang masih open (WIN/LOSS/EXPIRED) dan menulis out/history.json.
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const html = fs.readFileSync(path.join(here, 'index.html'), 'utf8');
const core = html.split('/*CORE_START*/')[1].split('/*CORE_END*/')[0];
const { analyze, composite, sim } = new Function(core + '\nreturn {analyze,composite,sim};')();

const env = (k, d) => process.env[k] ?? d;
const HOSTS = env('BINANCE_HOSTS', 'https://data-api.binance.vision,https://api.binance.com').split(',');
const OUT = env('OUT_FILE', path.join(here, 'out', 'history.json'));
const CFG = {
  thr: +env('THR', 55), W: { t: 45, f: 35, u: 20 }, topN: +env('TOPN', 40), minVol: +env('MINVOL', 25e6),
  maxRisk: +env('MAXRISK', 10), maxNew: +env('MAXNEW', 20), keep: +env('KEEP', 1500),
};
const TFS = [
  { id: '15m', ms: 9e5, max: 48 }, { id: '1h', ms: 36e5, max: 48 },
  { id: '4h', ms: 144e5, max: 30 }, { id: '1d', ms: 864e5, max: 20 },
].filter(t => env('TFS', '15m,1h,4h,1d').split(',').includes(t.id));
const tfBy = id => TFS.find(t => t.id === id);
const STABLE = new Set(['USDC', 'FDUSD', 'TUSD', 'USDP', 'DAI', 'BUSD', 'USDD', 'AEUR', 'EUR', 'EURI', 'USD1', 'PYUSD', 'XUSD', 'USDE', 'UST', 'USTC', 'GBP', 'TRY', 'BRL']);
const SUBIV = { '15m': '1m', '1h': '1m', '4h': '1m', '1d': '5m' };

let host = HOSTS[0];
async function bget(p) {
  let err;
  for (const h of [host, ...HOSTS.filter(x => x !== host)]) {
    try {
      const r = await fetch(h + p, { signal: AbortSignal.timeout(20000) });
      if (!r.ok) throw new Error(h + ' HTTP ' + r.status);
      host = h; return await r.json();
    } catch (e) { err = e; }
  }
  throw err;
}
async function pool(items, n, fn) {
  let i = 0;
  await Promise.all(Array.from({ length: n }, async () => {
    while (i < items.length) { const my = items[i++]; try { await fn(my); } catch (e) { console.warn('skip:', e.message); } }
  }));
}
const getK = async (s, tf, lim = 300) => {
  const raw = await bget(`/api/v3/klines?symbol=${s}&interval=${tf}&limit=${lim}`);
  if (raw.length && +raw[raw.length - 1][6] > Date.now()) raw.pop();
  return raw;
};

async function optionalJson(url) {
  try { const r = await fetch(url, { signal: AbortSignal.timeout(15000) }); return r.ok ? await r.json() : null; } catch { return null; }
}

async function main() {
  let db = { signals: [] };
  try { db = JSON.parse(fs.readFileSync(OUT, 'utf8')); } catch { /* mulai baru */ }
  let hist = Array.isArray(db.signals) ? db.signals : [];
  const now = Date.now();

  // 1. Daftar koin dan harga
  const tick = await bget('/api/v3/ticker/24hr');
  const list = tick.filter(t => t.symbol.endsWith('USDT') && !/(UP|DOWN|BULL|BEAR)USDT$/.test(t.symbol) &&
    !STABLE.has(t.symbol.slice(0, -4)) && +t.quoteVolume >= CFG.minVol && +t.lastPrice > 0)
    .sort((a, b) => b.quoteVolume - a.quoteVolume).slice(0, CFG.topN);
  if (!list.some(t => t.symbol === 'BTCUSDT')) { const b = tick.find(t => t.symbol === 'BTCUSDT'); if (b) list.push(b); }

  // 2. Data opsional (bisa gagal dari IP server, scan tetap jalan)
  const fut = host.includes('binance.vision') ? null : await optionalJson('https://fapi.binance.com/fapi/v1/premiumIndex');
  const funding = {}; if (Array.isArray(fut)) fut.forEach(x => { funding[x.symbol] = +x.lastFundingRate; });
  let cg = null;
  const g1 = await optionalJson('https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=250&page=1&sparkline=false&price_change_percentage=7d,30d');
  if (Array.isArray(g1)) { cg = {}; g1.forEach(x => { const s = x.symbol.toUpperCase(); if (!cg[s]) cg[s] = x; }); }

  // 3. Candle dan analisis
  const kl = {};
  const jobs = []; for (const tf of TFS) for (const t of list) jobs.push({ t, tf });
  await pool(jobs, 8, async j => { kl[j.t.symbol + '|' + j.tf.id] = await getK(j.t.symbol, j.tf.id); });
  const analyses = [];
  for (const tf of TFS) {
    const bk = kl['BTCUSDT|' + tf.id];
    const btcChg = bk && bk.length > 25 ? bk[bk.length - 1][4] / bk[bk.length - 25][4] - 1 : 0;
    for (const t of list) {
      const k = kl[t.symbol + '|' + tf.id]; if (!k) continue;
      const base = t.symbol.slice(0, -4);
      const a = analyze(t.symbol, k, { btcChg, funding, cg: cg ? cg[base.toUpperCase()] : null, price: +t.lastPrice });
      if (a) { a.base = base; a.tf = tf.id; a.C = composite(a, CFG.W); analyses.push(a); }
    }
  }
  const mtf = {}; for (const a of analyses) (mtf[a.sym] ??= []).push({ tf: a.tf, C: a.C });

  // 4. Sinyal baru (aturan sama dengan halaman: skor, teknikal+flow searah, TF lebih tinggi searah, SL maks)
  const cand = [];
  for (const a of analyses) {
    if (Math.abs(a.C) < CFG.thr) continue;
    const dir = a.C > 0 ? 1 : -1;
    if (!(a.tech * dir >= 10 && a.flow * dir >= 10)) continue;
    const me = tfBy(a.tf);
    const higher = (mtf[a.sym] || []).filter(x => tfBy(x.tf).ms > me.ms).sort((x, y) => tfBy(x.tf).ms - tfBy(y.tf).ms)[0];
    if (higher && !(higher.C * dir >= 10)) continue;
    const p = dir > 0 ? a.planL : a.planS;
    if (p.risk * 100 > CFG.maxRisk) continue;
    cand.push({ a, dir, C: a.C, p });
  }
  cand.sort((x, y) => Math.abs(y.C) - Math.abs(x.C));
  let added = 0;
  for (const r of cand) {
    if (added >= CFG.maxNew) break;
    const { a, p, dir } = r, ms = tfBy(a.tf).ms, key = a.sym + '|' + a.tf + '|' + dir;
    if (hist.some(s => s.key === key && (!s.done || s.cT === a.closeT))) continue;
    hist.push({
      key, sym: a.sym, base: a.base, tf: a.tf, dir, score: Math.round(Math.abs(r.C)), setup: a.setup,
      entry: p.entry, sl: p.sl, tp1: p.tp1, tp2: p.tp2, tp3: p.tp3, riskFrac: p.risk,
      t: now, cT: a.closeT, from: (Math.floor(now / ms) + 1) * ms, max: tfBy(a.tf).max, v: 2,
      status: 'open', lvl: 0, r: null, bars: 0, done: false,
    });
    added++;
  }

  // 5. Selesaikan sinyal open. Candle pertama hanya memuat harga SETELAH sinyal (dari candle kecil), bukan sebelum sinyal.
  async function preCandle(s) {
    if (s.pre) return s.pre;
    const ms = tfBy(s.tf)?.ms ?? 36e5;
    const start = Math.ceil(s.t / 6e4) * 6e4, end = Math.min(s.from - 1, now);
    if (end <= start) return null;
    const raw = await bget(`/api/v3/klines?symbol=${s.sym}&interval=${SUBIV[s.tf] || '1m'}&startTime=${start}&endTime=${end}&limit=1000`);
    if (!raw.length) return null;
    let hi = -Infinity, lo = Infinity; for (const x of raw) { hi = Math.max(hi, +x[2]); lo = Math.min(lo, +x[3]); }
    const k = [s.from - ms, 0, hi, lo, +raw[raw.length - 1][4], 0, s.from - 1];
    if (s.from <= now) s.pre = k;
    return k;
  }
  const open = hist.filter(s => !s.done);
  const groups = {}; open.forEach(s => (groups[s.sym + '|' + s.tf] ??= []).push(s));
  await pool(Object.keys(groups), 6, async g => {
    const [sym, tf] = g.split('|'), list2 = groups[g];
    const minFrom = Math.min(...list2.map(s => s.from));
    const raw = minFrom <= now ? await bget(`/api/v3/klines?symbol=${sym}&interval=${tf}&startTime=${minFrom}&limit=1000`) : [];
    for (const s of list2) {
      let pre = null; try { pre = await preCandle(s); } catch { /* lanjut tanpa */ }
      const cs = (pre ? [pre] : []).concat(raw.filter(k => +k[0] >= s.from)).slice(0, s.max);
      const res = sim(s, s.dir, cs, s.max, now);
      s.status = res.st; s.lvl = res.lvl; s.bars = res.bars; s.r = res.r; s.done = res.done;
    }
  });

  // 6. Simpan
  hist.sort((a, b) => a.t - b.t);
  hist = hist.slice(-CFG.keep);
  const out = {
    updated: now,
    params: { thr: CFG.thr, weights: CFG.W, topN: CFG.topN, minVolUSDT: CFG.minVol, maxRiskPct: CFG.maxRisk, tfs: TFS.map(t => t.id), source: host, coingecko: !!cg, funding: Array.isArray(fut) },
    signals: hist,
  };
  fs.mkdirSync(path.dirname(OUT), { recursive: true });
  fs.writeFileSync(OUT, JSON.stringify(out));
  const c = {}; hist.forEach(s => { c[s.status] = (c[s.status] || 0) + 1; });
  console.log(`OK ${new Date(now).toISOString()} sumber=${host} koin=${list.length} analisis=${analyses.length} baru=${added} total=${hist.length}`, c);
}
main().catch(e => { console.error('GAGAL:', e.message); process.exit(1); });
