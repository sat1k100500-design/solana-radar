'use strict';

/**
 * Every pump.fun launch straight from chain logs (logsSubscribe on the pump.fun mint authority, which signs
 * only token creations).
 *
 * Why: PumpPortal's free stream delivered ~23% of launches (2026-12-10: 28 of 120 in 3 min), and the
 * runners the radar later showed were among the missed ones.
 *
 * Sources: two free public RPC websockets at once (PublicNode caught 98%, mainnet-beta 80% in a 3-min test;
 * deduped by signature). Helius (metered at 20 credits per MB, the full feed is ~22 MB/h) is opened only while
 * both public feeds are silent, and closed again once they resume.
 */

const B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';
const PUMP_MINT_AUTHORITY = 'TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM';
const PUBLIC_FEEDS = {
  publicnode: 'wss://solana-rpc.publicnode.com',
  mainnet: 'wss://api.mainnet-beta.solana.com'
};
const SILENCE_MS = 60_000;          // launches arrive ~40/min; a minute of silence from every public feed = outage
const HELIUS_RELEASE_MS = 120_000;  // public feeds healthy this long → close the Helius fallback

function base58(buf) {
  let n = BigInt('0x' + (Buffer.from(buf).toString('hex') || '0'));
  let s = '';
  while (n > 0n) { s = B58[Number(n % 58n)] + s; n /= 58n; }
  for (const b of buf) { if (b === 0) s = '1' + s; else break; }
  return s;
}

/**
 * CreateEvent (anchor): disc(8) name symbol uri (borsh u32-len strings) mint bonding_curve user creator ...
 * TradeEvent of the dev buy in the same tx: disc(8) mint(32) sol_amount u64 token_amount u64 is_buy u8 ...
 */
function parseCreateLogs(logs) {
  const datas = (logs || []).filter((l) => l.startsWith('Program data: ')).map((l) => Buffer.from(l.slice(14), 'base64'));
  let ev = null;
  let mintBytes = null;
  for (const d of datas) {
    try {
      let o = 8;
      const str = () => { const n = d.readUInt32LE(o); if (n > 400) throw new Error('len'); o += 4; const s = d.subarray(o, o + n).toString('utf8'); o += n; return s; };
      const name = str(); const symbol = str(); const uri = str();
      if (o + 128 > d.length) continue;
      mintBytes = d.subarray(o, o + 32);
      ev = {
        name, symbol, uri,
        mint: base58(mintBytes),
        bondingCurve: base58(d.subarray(o + 32, o + 64)),
        user: base58(d.subarray(o + 64, o + 96)),
        creator: base58(d.subarray(o + 96, o + 128)),
        devBuySol: 0
      };
      break;
    } catch { /* not a CreateEvent */ }
  }
  if (!ev) return null;
  for (const d of datas) {
    if (d.length >= 57 && d.subarray(8, 40).equals(mintBytes) && d[56] === 1) {
      ev.devBuySol = Number(d.readBigUInt64LE(40)) / 1e9;
      break;
    }
  }
  return ev;
}

/**
 * @param {object} opts
 * @param {(ev: object, source: string) => void} opts.onCreate  called once per launch (deduped)
 * @param {() => string} opts.getHeliusKey
 * @param {(credits: number) => void} opts.chargeHelius  books Helius streaming credits
 * @param {() => boolean} opts.heliusAllowed
 */
function startPumpCreateFeed(opts) {
  const seen = new Map(); // signature → ts (dedupe across feeds)
  const feeds = {};
  const stats = { bySource: {}, lastPublicAt: Date.now(), heliusOpenSince: 0, heliusBytes: 0, heliusSessions: 0 };
  let stopped = false;
  let heliusBytesUnbooked = 0;
  const lastAt = {}; // feed → last notification (or open) time

  function handle(source, raw) {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    const v = m?.params?.result?.value;
    if (!v || v.err || !v.signature) return;
    if (source !== 'helius') stats.lastPublicAt = Date.now();
    lastAt[source] = Date.now();
    if (seen.has(v.signature)) return;
    seen.set(v.signature, Date.now());
    const ev = parseCreateLogs(v.logs);
    if (!ev) return;
    stats.bySource[source] = (stats.bySource[source] || 0) + 1;
    try { opts.onCreate(ev, source); } catch { /* caller errors must not kill the feed */ }
  }

  function open(name, url) {
    if (stopped) return;
    let ws;
    try { ws = new WebSocket(url); } catch { setTimeout(() => open(name, url), 5_000); return; }
    feeds[name] = ws;
    lastAt[name] = Date.now();
    ws.onopen = () => ws.send(JSON.stringify({
      jsonrpc: '2.0', id: 1, method: 'logsSubscribe',
      params: [{ mentions: [PUMP_MINT_AUTHORITY] }, { commitment: 'confirmed' }]
    }));
    ws.onmessage = (e) => {
      if (name === 'helius') { stats.heliusBytes += e.data.length; heliusBytesUnbooked += e.data.length; }
      handle(name, e.data);
    };
    ws.onerror = () => {};
    ws.onclose = () => {
      if (feeds[name] === ws) delete feeds[name];
      if (stopped) return;
      if (name === 'helius' && !stats.heliusOpenSince) return; // closed on purpose
      setTimeout(() => open(name, url), name === 'helius' ? 5_000 : 1_000);
    };
  }

  for (const [name, url] of Object.entries(PUBLIC_FEEDS)) open(name, url);

  const timer = setInterval(() => {
    const now = Date.now();
    for (const [sig, ts] of seen) { if (now - ts > 10 * 60_000) seen.delete(sig); else break; }
    // Book Helius streaming credits (20 per MB)
    if (heliusBytesUnbooked > 0) {
      try { opts.chargeHelius(Math.ceil((heliusBytesUnbooked / 1e6) * 20)); } catch {}
      heliusBytesUnbooked = 0;
    }
    const publicSilent = now - stats.lastPublicAt > SILENCE_MS;
    const key = opts.getHeliusKey?.();
    if (publicSilent && !stats.heliusOpenSince && key && opts.heliusAllowed?.()) {
      stats.heliusOpenSince = now;
      stats.heliusSessions++;
      open('helius', `wss://mainnet.helius-rpc.com/?api-key=${encodeURIComponent(key)}`);
    } else if (stats.heliusOpenSince && (
      (!publicSilent && now - stats.heliusOpenSince > HELIUS_RELEASE_MS) || !opts.heliusAllowed?.()
    )) {
      stats.heliusOpenSince = 0;
      try { feeds.helius?.close(); } catch {}
    }
    // One public socket open but silent while the other still delivers (2026-12-11: PublicNode accepted the
    // subscription and then sent nothing for 20+ min) → recycle just that one
    for (const name of Object.keys(PUBLIC_FEEDS)) {
      if (feeds[name] && now - (lastAt[name] || 0) > SILENCE_MS * 2 && now - stats.lastPublicAt < SILENCE_MS) {
        lastAt[name] = now;
        try { feeds[name].close(); } catch {}
      }
    }
    // A public socket that stays open but went quiet → recycle it
    if (now - stats.lastPublicAt > SILENCE_MS * 2) {
      for (const name of Object.keys(PUBLIC_FEEDS)) { try { feeds[name]?.close(); } catch {} }
      stats.lastPublicAt = now - SILENCE_MS; // give the reconnect a minute before recycling again
    }
  }, 10_000);

  return {
    stats,
    connected: () => Object.keys(feeds).filter((k) => feeds[k]?.readyState === 1),
    stop() {
      stopped = true;
      clearInterval(timer);
      for (const ws of Object.values(feeds)) { try { ws.close(); } catch {} }
    }
  };
}

module.exports = { startPumpCreateFeed, parseCreateLogs, PUMP_MINT_AUTHORITY };
