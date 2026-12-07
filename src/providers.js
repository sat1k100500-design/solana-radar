const { RateLimiter, TTLCache, fetchJson } = require('./rateLimiter');
const { BLACKLIST_MINTS } = require('./config');

const dexLimiter = new RateLimiter(350);
const geckoLimiter = new RateLimiter(2300); // ~26 req/min to stay safely under GeckoTerminal free tier
const rugLimiter = new RateLimiter(650);
const heliusLimiter = new RateLimiter(450);

const cache = new TTLCache(1500);

async function cached(key, ttlMs, fn) {
  const hit = cache.get(key);
  if (hit !== undefined) return hit;
  const val = await fn();
  if (val !== undefined && val !== null) {
    cache.set(key, val, ttlMs);
  }
  return val;
}

// --- DexScreener (Free, No Key) ---

async function getDexCandidateMints() {
  return cached('dex:candidates', 60_000, async () => {
    const urls = [
      'https://api.dexscreener.com/token-boosts/latest/v1',
      'https://api.dexscreener.com/token-boosts/top/v1',
      'https://api.dexscreener.com/token-profiles/latest/v1'
    ];
    const mints = new Set();
    for (const url of urls) {
      try {
        const data = await dexLimiter.schedule(() => fetchJson(url));
        if (Array.isArray(data)) {
          for (const item of data) {
            if (item?.chainId === 'solana' && item.tokenAddress && !BLACKLIST_MINTS.has(item.tokenAddress)) {
              mints.add(item.tokenAddress);
            }
          }
        }
      } catch {
        // Non-fatal; continue with other sources
      }
    }
    return [...mints];
  });
}

async function getDexTokensBatch(mints) {
  const unique = [...new Set(mints.filter((m) => m && !BLACKLIST_MINTS.has(m)))];
  const byMint = new Map();

  for (let i = 0; i < unique.length; i += 30) {
    const chunk = unique.slice(i, i + 30);
    const cacheKey = `dex:batch:${chunk.join(',')}`;
    const pairs = await cached(cacheKey, 25_000, async () => {
      try {
        const data = await dexLimiter.schedule(() =>
          fetchJson(`https://api.dexscreener.com/tokens/v1/solana/${chunk.join(',')}`)
        );
        return Array.isArray(data) ? data : [];
      } catch {
        return [];
      }
    });

    for (const pair of pairs) {
      if (pair?.chainId !== 'solana' || !pair?.baseToken?.address) continue;
      const mint = pair.baseToken.address;
      const liq = Number(pair?.liquidity?.usd || 0);
      const prev = byMint.get(mint);
      if (!prev || liq > Number(prev?.liquidity?.usd || 0)) {
        byMint.set(mint, pair);
      }
    }
  }
  return byMint;
}

// --- GeckoTerminal (Free, No Key) ---

async function getGeckoSolanaPools() {
  return cached('gecko:pools', 90_000, async () => {
    const endpoints = [
      'https://api.geckoterminal.com/api/v2/networks/solana/trending_pools?page=1',
      'https://api.geckoterminal.com/api/v2/networks/solana/trending_pools?page=2',
      'https://api.geckoterminal.com/api/v2/networks/solana/pools?page=1&sort=h24_volume_usd_desc'
    ];
    const results = [];
    const seen = new Set();

    for (const url of endpoints) {
      try {
        const res = await geckoLimiter.schedule(() => fetchJson(url));
        for (const item of res?.data || []) {
          const baseId = item?.relationships?.base_token?.data?.id || '';
          const mint = baseId.replace(/^solana_/, '');
          const poolAddress = item?.attributes?.address;
          if (!mint || !poolAddress || BLACKLIST_MINTS.has(mint) || seen.has(mint)) continue;
          seen.add(mint);
          results.push({
            mint,
            poolAddress,
            name: item?.attributes?.name || '',
            fdvUsd: Number(item?.attributes?.fdv_usd || 0),
            reserveUsd: Number(item?.attributes?.reserve_in_usd || 0),
            createdAt: item?.attributes?.pool_created_at || null
          });
        }
      } catch {
        // Continue if one page rate-limits
      }
    }
    return results;
  });
}

async function getGeckoOhlcv(poolAddress, aggregate = 15, limit = 96) {
  if (!poolAddress) return [];
  return cached(`gecko:ohlcv:${poolAddress}:${aggregate}:${limit}`, 180_000, async () => {
    try {
      const url = `https://api.geckoterminal.com/api/v2/networks/solana/pools/${poolAddress}/ohlcv/minute?aggregate=${aggregate}&limit=${limit}`;
      const res = await geckoLimiter.schedule(() => fetchJson(url));
      const list = res?.data?.attributes?.ohlcv_list || [];
      // Sort ascending by timestamp: [ts, open, high, low, close, volume]
      return [...list].sort((a, b) => a[0] - b[0]);
    } catch {
      return [];
    }
  });
}

async function getGeckoPoolTrades(poolAddress, minUsd = 15) {
  if (!poolAddress) return [];
  return cached(`gecko:trades:${poolAddress}`, 120_000, async () => {
    try {
      const url = `https://api.geckoterminal.com/api/v2/networks/solana/pools/${poolAddress}/trades?trade_volume_in_usd_greater_than=${minUsd}`;
      const res = await geckoLimiter.schedule(() => fetchJson(url));
      return (res?.data || []).map((item) => {
        const a = item.attributes || {};
        return {
          blockNumber: Number(a.block_number || 0),
          ts: a.block_timestamp ? Date.parse(a.block_timestamp) : Date.now(),
          txHash: a.tx_hash || '',
          wallet: a.tx_from_address || '',
          kind: a.kind || '', // 'buy' or 'sell'
          volumeUsd: Number(a.volume_in_usd || 0),
          priceUsd: a.kind === 'buy'
            ? Number(a.price_to_in_usd || 0)
            : Number(a.price_from_in_usd || 0),
          fromToken: a.from_token_address || '',
          toToken: a.to_token_address || ''
        };
      }).filter((t) => t.wallet && (t.kind === 'buy' || t.kind === 'sell'));
    } catch {
      return [];
    }
  });
}

// --- RugCheck (Free, No Key) ---

async function getRugCheckReport(mint) {
  if (!mint) return null;
  return cached(`rug:${mint}`, 900_000, async () => {
    try {
      const data = await rugLimiter.schedule(() =>
        fetchJson(`https://api.rugcheck.xyz/v1/tokens/${mint}/report`)
      );
      if (!data || typeof data !== 'object') return null;

      const known = data.knownAccounts || {};
      const marketAddrs = new Set((data.markets || []).map((m) => m.pubkey).filter(Boolean));
      const nonLpHolders = (data.topHolders || []).filter((h) => {
        const ownerType = known[h.owner]?.type || known[h.address]?.type || '';
        if (ownerType === 'AMM' || ownerType === 'LP' || ownerType === 'LOCKER') return false;
        if (marketAddrs.has(h.owner) || marketAddrs.has(h.address)) return false;
        return true;
      });

      const top10Pct = nonLpHolders.slice(0, 10).reduce((acc, h) => acc + Number(h.pct || 0), 0);
      const totalSupply = Number(data.token?.supply || 0);
      const creatorBal = Number(data.creatorBalance || 0);
      const creatorPct = totalSupply > 0 ? (creatorBal / totalSupply) * 100 : 0;

      let devStatus = 'Sold (CTO)';
      if (creatorPct >= 5) devStatus = `Holds ${creatorPct.toFixed(1)}%`;
      else if (creatorPct >= 0.2) devStatus = `Holds ${creatorPct.toFixed(2)}%`;

      return {
        mintAuthority: data.token?.mintAuthority || null,
        freezeAuthority: data.token?.freezeAuthority || null,
        totalHolders: Number(data.totalHolders || 0),
        top10Pct: Number(top10Pct.toFixed(2)),
        creator: data.creator || null,
        creatorPct: Number(creatorPct.toFixed(2)),
        devStatus,
        insidersCount: Number(data.graphInsidersDetected || 0),
        scoreNorm: Number(data.score_normalised ?? data.score ?? 0),
        risks: (data.risks || []).map((r) => ({ name: r.name, level: r.level, value: r.value || '' }))
      };
    } catch {
      return null;
    }
  });
}

// --- Helius Enhanced API (Optional Free Key for Deep Wallet Audit & Live Tracking) ---

async function getHeliusWalletSwaps(wallet, apiKey, limit = 80) {
  if (!wallet || !apiKey) return [];
  return cached(`helius:swaps:${wallet}`, 300_000, async () => {
    const url = `https://api.helius.xyz/v0/addresses/${wallet}/transactions?api-key=${encodeURIComponent(apiKey)}&type=SWAP&limit=${limit}`;
    const data = await heliusLimiter.schedule(() => fetchJson(url));
    return Array.isArray(data) ? data : [];
  });
}

async function getHeliusWalletFunding(wallet, apiKey) {
  if (!wallet || !apiKey) return null;
  return cached(`helius:fund:${wallet}`, 3_600_000, async () => {
    const url = `https://api.helius.xyz/v0/addresses/${wallet}/transactions?api-key=${encodeURIComponent(apiKey)}&type=TRANSFER&limit=25`;
    const data = await heliusLimiter.schedule(() => fetchJson(url));
    return Array.isArray(data) ? data : [];
  });
}

module.exports = {
  getDexCandidateMints,
  getDexTokensBatch,
  getGeckoSolanaPools,
  getGeckoOhlcv,
  getGeckoPoolTrades,
  getRugCheckReport,
  getHeliusWalletSwaps,
  getHeliusWalletFunding
};
