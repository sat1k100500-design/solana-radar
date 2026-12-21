const { RateLimiter, TTLCache, fetchJson } = require('./rateLimiter');
const { CHAIN_META, normalizeChain, isEvmChain, normalizeAddress, isBlacklistedMint } = require('./config');

const dexLimiter = new RateLimiter(500); // <=120 req/min (Dexscreener blocked our IP on 2026-12-09 at ~350ms spacing)
const geckoLimiter = new RateLimiter(2300); // ~26 req/min to stay safely under GeckoTerminal free tier
const rugLimiter = new RateLimiter(650);
const bscSecLimiter = new RateLimiter(500);
const { heliusEnhanced, heliusRpc } = require('./heliusGate');

const cache = new TTLCache(2000);

async function cached(key, ttlMs, fn) {
  const hit = cache.get(key);
  if (hit !== undefined) return hit;
  const val = await fn();
  if (val !== undefined && val !== null) {
    cache.set(key, val, ttlMs);
  }
  return val;
}

// --- DexScreener (Free, No Key, Multi-Chain) ---

/**
 * Health + circuit breaker. When Dexscreener stops answering (IP block / outage), every call used to wait
 * 12s × 3 retries, stretching a scan to 8+ minutes. After 3 straight failures and 3 min without success,
 * calls fail fast and only one probe goes out every 90s. The local runner reads getDexHealth() to hand
 * the work to the GitHub Actions fallback (different IP) while the block lasts.
 */
const dexHealth = { okAt: Date.now(), failAt: 0, fails: 0, probeAt: 0 };
function dexIsDown() {
  return dexHealth.fails >= 3 && Date.now() - dexHealth.okAt > 3 * 60_000;
}
async function dexFetch(url) {
  const down = dexIsDown();
  if (down) {
    if (Date.now() - dexHealth.probeAt < 90_000) throw new Error('dexscreener unavailable (circuit open)');
    dexHealth.probeAt = Date.now();
  }
  try {
    const data = await dexLimiter.schedule(() => fetchJson(url, { retries: down ? 0 : 1, timeoutMs: 10000 }));
    dexHealth.okAt = Date.now();
    dexHealth.fails = 0;
    return data;
  } catch (err) {
    dexHealth.fails++;
    dexHealth.failAt = Date.now();
    throw err;
  }
}
function getDexHealth() {
  return { ...dexHealth, down: dexIsDown() };
}

// Per-mint cache: overlapping batches (scan, journal, telegram, curve) reuse a pair fetched <25s ago
const DEX_MINT_TTL = 25_000;
const dexMintCache = new Map(); // mint -> { pair|null, at }

/** Pairs still held in the cache (any age): lets the revival radar pick up old coins other modules already met. */
function peekDexPairs(chain) {
  const out = [];
  for (const [k, v] of dexMintCache) if (v.pair && k.startsWith(`${chain}:`)) out.push(v.pair);
  return out;
}

async function getDexCandidateMints(chain = 'solana') {
  const c = normalizeChain(chain);
  const dexId = CHAIN_META[c]?.dexId || c;
  return cached(`dex:candidates:${c}`, 60_000, async () => {
    const urls = [
      'https://api.dexscreener.com/token-boosts/latest/v1',
      'https://api.dexscreener.com/token-boosts/top/v1',
      'https://api.dexscreener.com/token-profiles/latest/v1'
    ];
    const mints = new Set();

    for (const url of urls) {
      try {
        const data = await dexFetch(url);
        if (Array.isArray(data)) {
          for (const item of data) {
            if (item?.chainId === dexId && item.tokenAddress && !isBlacklistedMint(item.tokenAddress, c)) {
              mints.add(normalizeAddress(item.tokenAddress, c));
            }
          }
        }
      } catch {
        // Non-fatal; continue with other sources
      }
    }

    // For BNB Chain (BSC), enrich discovery with Four.meme (*4444) & PancakeSwap active memecoins
    if (c === 'bsc') {
      const searchQueries = ['4444', 'pancakeswap'];
      for (const q of searchQueries) {
        try {
          const data = await dexFetch(`https://api.dexscreener.com/latest/dex/search?q=${encodeURIComponent(q)}`);
          for (const pair of data?.pairs || []) {
            if (pair?.chainId !== 'bsc' || !pair?.baseToken?.address) continue;
            const addr = normalizeAddress(pair.baseToken.address, 'bsc');
            if (!isBlacklistedMint(addr, 'bsc') && Number(pair?.liquidity?.usd || 0) >= 8000) {
              mints.add(addr);
            }
          }
        } catch {
          // Non-fatal
        }
      }
    }

    return [...mints];
  });
}

function isConstantProductAmm(pair) {
  const dex = String(pair?.dexId || '').toLowerCase();
  const labels = (pair?.labels || []).map((l) => String(l).toLowerCase());
  const isConcentrated = labels.some((l) =>
    l.includes('clmm') || l.includes('dlmm') || l.includes('v3') || l.includes('v4') ||
    l.includes('whirlpool') || l.includes('stable') || l.includes('infinity')
  );
  if (isConcentrated) return false;
  if (dex === 'pumpswap') return true;
  if (dex === 'raydium') return true; // AMM v4 / CPMM
  if ((dex === 'pancakeswap' || dex === 'uniswap') && labels.includes('v2')) return true;
  return false;
}

/**
 * Guard against DexScreener dust-trade rounding glitches (e.g. a 2-lamport buy for 1 raw token unit on a dead
 * PumpSwap pool reporting priceNative=0.002 SOL → $114M MCap and $96M fake liquidity.usd while liquidity.quote is ~$200)
 * and fake single-sided concentrated pools.
 */
function sanitizeDexPair(pair) {
  if (!pair || typeof pair !== 'object') return pair;
  const pNat = Number(pair.priceNative || 0);
  const pUsd = Number(pair.priceUsd || 0);
  const bL = Number(pair.liquidity?.base || 0);
  const qL = Number(pair.liquidity?.quote || 0);
  if (!(pNat > 0 && pUsd > 0 && bL > 0 && qL > 0)) return pair;

  const qPriceUsd = pUsd / pNat;
  const quoteSideUsd = qL * qPriceUsd;
  const ammPriceNative = qL / bL;
  const ratio = pNat / ammPriceNative; // === (bL * pUsd) / (qL * qPriceUsd)

  if (isConstantProductAmm(pair) && (ratio > 3 || ratio < 0.33)) {
    const scale = ammPriceNative / pNat;
    const trueLiqUsd = Number((quoteSideUsd * 2).toFixed(2));
    return {
      ...pair,
      priceNative: String(ammPriceNative),
      priceUsd: String(ammPriceNative * qPriceUsd),
      marketCap: Number(pair.marketCap) > 0 ? Number(pair.marketCap) * scale : pair.marketCap,
      fdv: Number(pair.fdv) > 0 ? Number(pair.fdv) * scale : pair.fdv,
      liquidity: { ...pair.liquidity, usd: trueLiqUsd },
      _priceCorrected: true
    };
  }

  // Non-constant-product DEX (CLMM / DLMM / V3): cap fake base-side liquidity inflation when >96% one-sided
  if (ratio > 25 && quoteSideUsd < 10_000) {
    return {
      ...pair,
      liquidity: { ...pair.liquidity, usd: Number((quoteSideUsd * 2).toFixed(2)) },
      _suspectPrice: true
    };
  }

  return pair;
}

function effectivePairLiqUsd(pair) {
  const liqUsd = Number(pair?.liquidity?.usd || 0);
  const pNat = Number(pair?.priceNative || 0);
  const pUsd = Number(pair?.priceUsd || 0);
  const qL = Number(pair?.liquidity?.quote || 0);
  if (pNat > 0 && pUsd > 0 && qL > 0) {
    const quoteSideUsd = qL * (pUsd / pNat);
    return Math.min(liqUsd, quoteSideUsd * 2.5);
  }
  return liqUsd;
}

async function getDexTokensBatch(mints, chain = 'solana') {
  const c = normalizeChain(chain);
  const dexId = CHAIN_META[c]?.dexId || c;
  const unique = [...new Set(
    mints
      .filter((m) => m && !isBlacklistedMint(m, c))
      .map((m) => normalizeAddress(m, c))
  )];
  const byMint = new Map();
  const now = Date.now();
  const stale = [];
  for (const m of unique) {
    const hit = dexMintCache.get(`${c}:${m}`);
    if (hit && now - hit.at < DEX_MINT_TTL) {
      if (hit.pair) byMint.set(m, hit.pair);
    } else {
      stale.push(m);
    }
  }

  for (let i = 0; i < stale.length; i += 30) {
    const chunk = stale.slice(i, i + 30);
    let pairs;
    try {
      const data = await dexFetch(`https://api.dexscreener.com/tokens/v1/${dexId}/${chunk.join(',')}`);
      pairs = Array.isArray(data) ? data : [];
    } catch {
      continue; // unknown, not "no pair": don't cache, callers treat as missing this round
    }

    const best = new Map();
    for (const rawPair of pairs) {
      if (rawPair?.chainId !== dexId || !rawPair?.baseToken?.address) continue;
      const pair = sanitizeDexPair(rawPair);
      const mint = normalizeAddress(pair.baseToken.address, c);
      const liq = effectivePairLiqUsd(pair);
      const prev = best.get(mint);
      const prevLiq = prev ? effectivePairLiqUsd(prev) : -1;
      const preferNew = !prev
        || (prev._suspectPrice && !pair._suspectPrice)
        || (Boolean(prev._suspectPrice) === Boolean(pair._suspectPrice) && liq > prevLiq);
      if (preferNew) best.set(mint, pair);
    }
    const at = Date.now();
    for (const m of chunk) {
      const pair = best.get(m) || null;
      dexMintCache.set(`${c}:${m}`, { pair, at });
      if (pair) byMint.set(m, pair);
    }
  }
  if (dexMintCache.size > 5000) {
    for (const [k, v] of dexMintCache) if (Date.now() - v.at > DEX_MINT_TTL) dexMintCache.delete(k);
  }
  return byMint;
}

// --- GeckoTerminal (Free, No Key, Multi-Chain) ---

async function getGeckoPools(chain = 'solana') {
  const c = normalizeChain(chain);
  const net = CHAIN_META[c]?.geckoNetwork || c;
  const ttlMs = c === 'eth' ? 180_000 : 90_000;
  return cached(`gecko:pools:${c}`, ttlMs, async () => {
    let endpoints;
    if (c === 'bsc') {
      endpoints = [
        'https://api.geckoterminal.com/api/v2/networks/bsc/trending_pools?page=1',
        'https://api.geckoterminal.com/api/v2/networks/bsc/new_pools?page=1',
        'https://api.geckoterminal.com/api/v2/networks/bsc/dexes/pancakeswap_v2/pools?page=1&sort=h24_volume_usd_desc'
      ];
    } else if (c === 'eth') {
      // Lightweight observer mode: only 2 endpoints (trending + volume leaders, no fresh new_pools rugs)
      endpoints = [
        'https://api.geckoterminal.com/api/v2/networks/eth/trending_pools?page=1',
        'https://api.geckoterminal.com/api/v2/networks/eth/pools?page=1&sort=h24_volume_usd_desc'
      ];
    } else {
      endpoints = [
        'https://api.geckoterminal.com/api/v2/networks/solana/trending_pools?page=1',
        'https://api.geckoterminal.com/api/v2/networks/solana/trending_pools?page=2',
        'https://api.geckoterminal.com/api/v2/networks/solana/pools?page=1&sort=h24_volume_usd_desc'
      ];
    }

    const prefix = `${net}_`;
    const results = [];
    const seen = new Set();

    for (const url of endpoints) {
      try {
        const res = await geckoLimiter.schedule(() => fetchJson(url));
        for (const item of res?.data || []) {
          const baseId = item?.relationships?.base_token?.data?.id || '';
          const rawMint = baseId.startsWith(prefix) ? baseId.slice(prefix.length) : baseId;
          const mint = normalizeAddress(rawMint, c);
          const poolAddress = normalizeAddress(item?.attributes?.address, c);
          if (!mint || !poolAddress || isBlacklistedMint(mint, c) || seen.has(mint)) continue;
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

async function getGeckoSolanaPools() {
  return getGeckoPools('solana');
}

async function getGeckoOhlcv(poolAddress, aggregate = 15, limit = 96, chain = 'solana', timeframe = 'minute') {
  if (!poolAddress) return [];
  const c = normalizeChain(chain);
  const net = CHAIN_META[c]?.geckoNetwork || c;
  const pAddr = normalizeAddress(poolAddress, c);
  return cached(`gecko:ohlcv:${c}:${pAddr}:${timeframe}:${aggregate}:${limit}`, 180_000, async () => {
    try {
      const url = `https://api.geckoterminal.com/api/v2/networks/${net}/pools/${pAddr}/ohlcv/${timeframe}?aggregate=${aggregate}&limit=${limit}`;
      const res = await geckoLimiter.schedule(() => fetchJson(url));
      const list = res?.data?.attributes?.ohlcv_list || [];
      return [...list].sort((a, b) => a[0] - b[0]);
    } catch {
      return [];
    }
  });
}

async function getGeckoPoolTrades(poolAddress, minUsd = 15, chain = 'solana') {
  if (!poolAddress) return [];
  const c = normalizeChain(chain);
  const net = CHAIN_META[c]?.geckoNetwork || c;
  const pAddr = normalizeAddress(poolAddress, c);
  return cached(`gecko:trades:${c}:${pAddr}`, 120_000, async () => {
    try {
      const url = `https://api.geckoterminal.com/api/v2/networks/${net}/pools/${pAddr}/trades?trade_volume_in_usd_greater_than=${minUsd}`;
      const res = await geckoLimiter.schedule(() => fetchJson(url));
      return (res?.data || []).map((item) => {
        const a = item.attributes || {};
        return {
          blockNumber: Number(a.block_number || 0),
          ts: a.block_timestamp ? Date.parse(a.block_timestamp) : Date.now(),
          txHash: a.tx_hash || '',
          wallet: normalizeAddress(a.tx_from_address || '', c),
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

// --- Solana On-Chain Mint Safety (Free Public RPC) + RugCheck ---

const solRpcLimiter = new RateLimiter(400);
const SOL_PUBLIC_RPC = process.env.SOLANA_RPC_URL || 'https://api.mainnet-beta.solana.com';
const TOKEN_2022_PROGRAM = 'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb';

async function getSolanaMintOnchainSafety(mint) {
  if (!mint) return null;
  return cached(`solmint:${mint}`, 900_000, async () => {
    try {
      const data = await solRpcLimiter.schedule(async () => {
        const ctrl = new AbortController();
        const timer = setTimeout(() => ctrl.abort(), 6500);
        try {
          const res = await fetch(SOL_PUBLIC_RPC, {
            method: 'POST',
            headers: { 'content-type': 'application/json', 'accept': 'application/json' },
            body: JSON.stringify({
              jsonrpc: '2.0',
              id: 1,
              method: 'getAccountInfo',
              params: [mint, { encoding: 'jsonParsed' }]
            }),
            signal: ctrl.signal
          });
          if (!res.ok) return null;
          return await res.json();
        } finally {
          clearTimeout(timer);
        }
      });
      const val = data?.result?.value;
      const info = val?.data?.parsed?.info;
      if (!info) return null;

      const isToken2022 = val.owner === TOKEN_2022_PROGRAM;
      const extensions = Array.isArray(info.extensions) ? info.extensions : [];
      const dangerousExtensions = [];
      let transferFeePct = 0;

      for (const ext of extensions) {
        const name = String(ext?.extension || '');
        if (name === 'permanentDelegate' && ext?.state?.delegate) {
          dangerousExtensions.push('permanentDelegate');
        } else if (name === 'pausableConfig') {
          dangerousExtensions.push('pausableConfig');
        } else if (name === 'transferHook' && ext?.state?.programId) {
          dangerousExtensions.push('transferHook');
        } else if (name === 'defaultAccountState' && String(ext?.state?.state || '').toLowerCase() === 'frozen') {
          dangerousExtensions.push('defaultFrozen');
        } else if (name === 'transferFeeConfig') {
          const bps = Math.max(
            Number(ext?.state?.newerTransferFee?.transferFeeBasisPoints || 0),
            Number(ext?.state?.olderTransferFee?.transferFeeBasisPoints || 0)
          );
          transferFeePct = Number((bps / 100).toFixed(2));
        }
      }

      return {
        mintAuthority: info.mintAuthority || null,
        freezeAuthority: info.freezeAuthority || null,
        isToken2022,
        dangerousExtensions,
        transferFeePct
      };
    } catch {
      return null;
    }
  });
}

async function getRugCheckReport(mint) {
  if (!mint) return null;
  return cached(`rug:${mint}`, 900_000, async () => {
    const [rugRes, chainRes] = await Promise.allSettled([
      rugLimiter.schedule(() =>
        fetchJson(`https://api.rugcheck.xyz/v1/tokens/${mint}/report`)
      ),
      getSolanaMintOnchainSafety(mint)
    ]);

    const data = rugRes.status === 'fulfilled' && rugRes.value && typeof rugRes.value === 'object' ? rugRes.value : null;
    const onchain = chainRes.status === 'fulfilled' ? chainRes.value : null;
    if (!data && !onchain) return null;

    let top10Pct = -1;
    let totalHolders = 0;
    let creator = null;
    let creatorPct = 0;
    let devStatus = 'Unknown';
    let insidersCount = 0;
    let scoreNorm = -1;
    const risks = [];

    if (data) {
      const known = data.knownAccounts || {};
      const marketAddrs = new Set((data.markets || []).map((m) => m.pubkey).filter(Boolean));
      const nonLpHolders = (data.topHolders || []).filter((h) => {
        const ownerType = known[h.owner]?.type || known[h.address]?.type || '';
        if (ownerType === 'AMM' || ownerType === 'LP' || ownerType === 'LOCKER') return false;
        if (marketAddrs.has(h.owner) || marketAddrs.has(h.address)) return false;
        return true;
      });

      top10Pct = Number(nonLpHolders.slice(0, 10).reduce((acc, h) => acc + Number(h.pct || 0), 0).toFixed(2));
      totalHolders = Number(data.totalHolders || 0);
      const totalSupply = Number(data.token?.supply || 0);
      const creatorBal = Number(data.creatorBalance || 0);
      creatorPct = Number((totalSupply > 0 ? (creatorBal / totalSupply) * 100 : 0).toFixed(2));
      creator = data.creator || null;

      devStatus = 'Sold (CTO)';
      if (creatorPct >= 5) devStatus = `Holds ${creatorPct.toFixed(1)}%`;
      else if (creatorPct >= 0.2) devStatus = `Holds ${creatorPct.toFixed(2)}%`;

      insidersCount = Number(data.graphInsidersDetected || 0);
      scoreNorm = Number(data.score_normalised ?? data.score ?? 0);
      for (const r of data.risks || []) {
        risks.push({ name: r.name, level: r.level, value: r.value || '' });
      }
    }

    const mintAuthority = onchain?.mintAuthority || data?.token?.mintAuthority || null;
    const freezeAuthority = onchain?.freezeAuthority || data?.token?.freezeAuthority || null;
    const dangerousExtensions = onchain?.dangerousExtensions || [];
    const transferFeePct = Number(onchain?.transferFeePct || 0);

    if (dangerousExtensions.length) {
      risks.push({ name: 'Token-2022 dangerous extensions', level: 'danger', value: dangerousExtensions.join(', ') });
    }
    if (transferFeePct > 0) {
      risks.push({ name: 'Token-2022 Transfer Fee', level: transferFeePct > 5 ? 'danger' : 'warn', value: `${transferFeePct}%` });
    }

    return {
      chain: 'solana',
      mintAuthority,
      freezeAuthority,
      isToken2022: Boolean(onchain?.isToken2022),
      dangerousExtensions,
      transferFeePct,
      totalHolders,
      top10Pct,
      creator,
      creatorPct,
      devStatus,
      insidersCount,
      scoreNorm,
      risks
    };
  });
}

// --- EVM (BSC / Ethereum) Security: GoPlus Security + Honeypot.is (Free, No Key) ---

const ZERO_OR_DEAD = new Set([
  '',
  '0x0000000000000000000000000000000000000000',
  '0x000000000000000000000000000000000000dead',
  '0x0000000000000000000000000000000000000001'
]);

async function getEvmSecurityReport(address, chain = 'bsc') {
  if (!address) return null;
  const c = normalizeChain(chain);
  const evmChainId = CHAIN_META[c]?.evmChainId || 56;
  const addr = address.toLowerCase();
  return cached(`evmsec:${c}:${addr}`, 900_000, async () => {
    const [gpRes, hpRes] = await Promise.allSettled([
      bscSecLimiter.schedule(() =>
        fetchJson(`https://api.gopluslabs.io/api/v1/token_security/${evmChainId}?contract_addresses=${addr}`)
      ),
      bscSecLimiter.schedule(() =>
        fetchJson(`https://api.honeypot.is/v2/IsHoneypot?address=${addr}&chainID=${evmChainId}`)
      )
    ]);

    const gp = gpRes.status === 'fulfilled' ? (gpRes.value?.result?.[addr] || null) : null;
    const hp = hpRes.status === 'fulfilled' ? (hpRes.value || null) : null;
    if (!gp && !hp) return null;

    const isHoneypot = gp?.is_honeypot === '1' || hp?.honeypotResult?.isHoneypot === true;
    const gpBuyTax = gp?.buy_tax !== undefined && gp?.buy_tax !== '' ? Number(gp.buy_tax) * 100 : null;
    const gpSellTax = gp?.sell_tax !== undefined && gp?.sell_tax !== '' ? Number(gp.sell_tax) * 100 : null;
    const hpBuyTax = hp?.simulationSuccess && hp?.simulationResult?.buyTax != null ? Number(hp.simulationResult.buyTax) : null;
    const hpSellTax = hp?.simulationSuccess && hp?.simulationResult?.sellTax != null ? Number(hp.simulationResult.sellTax) : null;

    const buyTax = Number(Math.max(gpBuyTax || 0, hpBuyTax || 0).toFixed(1));
    const sellTax = Number(Math.max(gpSellTax || 0, hpSellTax || 0).toFixed(1));

    const isMintable = gp?.is_mintable === '1';
    const isProxy = gp?.is_proxy === '1' || hp?.contractCode?.isProxy === true;
    const isBlacklisted = gp?.is_blacklisted === '1';
    const canTakeBack = gp?.can_take_back_ownership === '1';
    const hiddenOwner = gp?.hidden_owner === '1';
    const ownerCanChangeBalance = gp?.owner_change_balance === '1';
    const transferPausable = gp?.transfer_pausable === '1';
    const cannotSellAll = gp?.cannot_sell_all === '1';
    const slippageModifiable = gp?.slippage_modifiable === '1';
    const openSource = gp ? gp.is_open_source === '1' : (hp?.contractCode?.openSource !== false);

    const ownerAddr = String(gp?.owner_address || '').toLowerCase();
    const ownerRenounced = ZERO_OR_DEAD.has(ownerAddr) && !hiddenOwner && !canTakeBack && !ownerCanChangeBalance;

    // Calculate non-LP, non-burn Top-10 holders % from GoPlus (do NOT blind-drop all contracts or Top10 becomes 0%)
    let top10Pct = -1;
    if (Array.isArray(gp?.holders) && gp.holders.length) {
      const lpTagRe = /(pancake|uniswap|sushiswap|biswap|apeswap|thena|pool|pair|\blp\b|burn|dead|lock|four\.?meme|router|vault|null|staking|bridge|gnosis|treasury)/i;
      const nonLp = gp.holders.filter((h) => {
        const a = String(h.address || '').toLowerCase();
        if (ZERO_OR_DEAD.has(a)) return false;
        if (Number(h.is_locked) === 1) return false;
        const tag = String(h.tag || '');
        if (lpTagRe.test(tag)) return false;
        return true;
      });
      if (nonLp.length > 0) {
        top10Pct = Number(
          nonLp.slice(0, 10).reduce((acc, h) => acc + Number(h.percent || 0) * 100, 0).toFixed(2)
        );
      }
    }

    const hpSimulated = hp?.simulationSuccess === true;
    const hpSuccessHolders = Number(hp?.holderAnalysis?.successful || 0);
    const hpFailedHolders = Number(hp?.holderAnalysis?.failed || 0);
    const hpSiphoned = Number(hp?.holderAnalysis?.siphoned || 0);
    const totalSupply = Number(gp?.total_supply || 0);

    const totalHolders = Number(gp?.holder_count || hp?.token?.totalHolders || 0);
    const creatorPct = Number(((Number(gp?.creator_percent || 0)) * 100).toFixed(2));

    let devStatus = ownerRenounced ? 'Renounced (CTO)' : 'Sold (Owner Active)';
    if (ownerCanChangeBalance) devStatus = 'DANGER: Can Change Balance';
    else if (hiddenOwner) devStatus = 'DANGER: Hidden Owner';
    else if (creatorPct >= 5) devStatus = `Holds ${creatorPct.toFixed(1)}%`;
    else if (creatorPct >= 0.2) devStatus = `Holds ${creatorPct.toFixed(2)}%`;

    const risks = [];
    if (isHoneypot) risks.push({ name: 'Honeypot detected', level: 'danger', value: 'Cannot sell' });
    if (hpSiphoned > 0) risks.push({ name: 'Holders siphoned', level: 'danger', value: `${hpSiphoned} wallets drained` });
    if (hpFailedHolders >= 3 && hpFailedHolders > hpSuccessHolders) {
      risks.push({ name: 'Holders failed to sell', level: 'danger', value: `${hpFailedHolders} failed / ${hpSuccessHolders} ok` });
    }
    if (c === 'eth' && !hpSimulated) risks.push({ name: 'Honeypot.is unverified', level: 'danger', value: 'No sell simulation' });
    if (ownerCanChangeBalance) risks.push({ name: 'Owner can change balance', level: 'danger', value: 'Yes' });
    if (hiddenOwner) risks.push({ name: 'Hidden owner', level: 'danger', value: 'Yes' });
    if (canTakeBack) risks.push({ name: 'Can reclaim ownership', level: 'danger', value: 'Yes' });
    if (transferPausable) risks.push({ name: 'Transfer pausable', level: 'danger', value: 'Can freeze trades' });
    if (cannotSellAll) risks.push({ name: 'Cannot sell all', level: 'danger', value: 'Sell restricted' });
    if (sellTax > 0 || buyTax > 0) risks.push({ name: 'Trade Tax', level: (sellTax > 5 || buyTax > 5) ? 'danger' : 'warn', value: `${buyTax}% / ${sellTax}%` });
    if (slippageModifiable) risks.push({ name: 'Tax modifiable', level: 'warn', value: 'Owner can raise tax' });
    if (isMintable) risks.push({ name: 'Mintable contract', level: 'danger', value: 'Owner can mint' });
    if (isProxy) risks.push({ name: 'Proxy contract', level: 'danger', value: 'Upgradeable' });
    if (isBlacklisted) risks.push({ name: 'Blacklist function', level: 'danger', value: 'Can block wallets' });
    if (!openSource) risks.push({ name: 'Unverified contract', level: 'warn', value: 'Not open-source' });

    return {
      chain: c,
      mintAuthority: isMintable ? 'mintable' : null,
      freezeAuthority: (isBlacklisted || transferPausable) ? 'blacklist' : null,
      isHoneypot,
      hpSimulated,
      hpSuccessHolders,
      hpFailedHolders,
      hpSiphoned,
      totalSupply,
      buyTax,
      sellTax,
      isMintable,
      isProxy,
      isBlacklisted,
      hiddenOwner,
      canTakeBack,
      ownerCanChangeBalance,
      transferPausable,
      cannotSellAll,
      slippageModifiable,
      openSource,
      ownerRenounced,
      totalHolders,
      top10Pct,
      creator: gp?.creator_address || null,
      creatorPct,
      devStatus,
      insidersCount: 0,
      scoreNorm: (isHoneypot || ownerCanChangeBalance || hpSiphoned > 0) ? 100 : Math.min(100, Math.round(
        sellTax * 3 + (isMintable ? 30 : 0) + (isProxy ? 25 : 0) + (hiddenOwner ? 35 : 0) + (transferPausable ? 30 : 0) + (cannotSellAll ? 30 : 0)
      )),
      risks
    };
  });
}

async function getBscSecurityReport(address) {
  return getEvmSecurityReport(address, 'bsc');
}

async function getTokenSecurityReport(mint, chain = 'solana') {
  return isEvmChain(chain)
    ? getEvmSecurityReport(mint, chain)
    : getRugCheckReport(mint);
}

// --- Helius Enhanced API (Solana Optional Free Key for Deep Wallet Audit & Live Tracking) ---

async function getHeliusWalletSwaps(wallet, apiKey, limit = 80, priority = 'live') {
  if (!wallet || !apiKey) return [];
  // No type=SWAP filter: Helius tags pump.fun / PumpSwap trades as UNKNOWN, so the filter hid most memecoin trades.
  // Callers parse native+token transfers themselves. At most 100 per page: page backwards with `before`.
  return cached(`helius:swaps:${wallet}:${limit}`, 300_000, async () => {
    // Dust-airdrop spam (someone else pays the fee) floods many wallets' history: keep only txs the wallet signed
    const out = [];
    let before = '';
    const maxPages = Math.min(3, Math.ceil(limit / 100)); // 100 credits per page
    for (let p = 0; p < maxPages && out.length < limit; p++) {
      const page = Math.min(100, Math.max(10, limit));
      const url = `https://api.helius.xyz/v0/addresses/${wallet}/transactions?api-key=${encodeURIComponent(apiKey)}&limit=${page}${before ? `&before=${before}` : ''}`;
      const data = await heliusEnhanced(url, priority);
      if (!Array.isArray(data) || !data.length) break;
      for (const tx of data) if (!tx.feePayer || tx.feePayer === wallet) out.push(tx);
      if (data.length < page) break;
      before = data[data.length - 1].signature;
      if (!before) break;
    }
    return out;
  });
}

async function getHeliusWalletFunding(wallet, apiKey) {
  if (!wallet || !apiKey) return null;
  return cached(`helius:fund:${wallet}`, 3_600_000, async () => {
    const url = `https://api.helius.xyz/v0/addresses/${wallet}/transactions?api-key=${encodeURIComponent(apiKey)}&type=TRANSFER&limit=25`;
    const data = await heliusEnhanced(url, 'bulk');
    return Array.isArray(data) ? data : [];
  });
}

/**
 * Fetch top token holder owner wallets for a Solana mint via Helius RPC.
 * Filters out the largest account (typically the AMM/LP vault) and deduplicates owners.
 */
async function getHeliusTopHolders(mint, apiKey, maxCount = 15) {
  if (!mint || !apiKey) return [];
  return cached(`helius:holders:${mint}`, 600_000, async () => {
    const rpcCall = (method, params) => heliusRpc(apiKey, method, params, 'bulk').catch(() => null);

    const largest = await rpcCall('getTokenLargestAccounts', [mint]);
    const accounts = largest?.result?.value || [];
    if (!accounts.length) return [];

    // Skip index 0 (usually LP/bonding vault) and inspect next up to 18 token accounts
    const taAddrs = accounts.slice(1, 1 + Math.max(maxCount, 18)).map((a) => a.address).filter(Boolean);
    if (!taAddrs.length) return [];

    const infoRes = await rpcCall('getMultipleAccounts', [taAddrs, { encoding: 'jsonParsed' }]);
    const infos = infoRes?.result?.value || [];
    const owners = [];
    const seen = new Set();
    for (const acc of infos) {
      const owner = acc?.data?.parsed?.info?.owner;
      if (!owner || seen.has(owner)) continue;
      // Skip known Raydium / Pump / Meteora / System authority prefixes if obviously program vaults
      if (owner === '5Q544fKrFoe6tsEbD7S8EmxGTJYAKtTVhAW5Q5pge4j1') continue; // Raydium Auth V4
      seen.add(owner);
      owners.push(owner);
      if (owners.length >= maxCount) break;
    }
    return owners;
  });
}

/**
 * Fetch unique active trader wallets (feePayer) who swapped on a winning Solana pool/mint via Helius Enhanced TX API.
 * Catches early dip-buyers and profit-takers who already exited the current top-20 holders list.
 */
async function getHeliusPoolEarlyTraders(poolOrMint, apiKey, maxCount = 15) {
  if (!poolOrMint || !apiKey) return [];
  return cached(`helius:traders:${poolOrMint}`, 600_000, async () => {
    // no type=SWAP: pump.fun / PumpSwap trades are tagged UNKNOWN by Helius and were invisible
    const url = `https://api.helius.xyz/v0/addresses/${poolOrMint}/transactions?api-key=${encodeURIComponent(apiKey)}&limit=100`;
    const txs = await heliusEnhanced(url, 'bulk');
    if (!Array.isArray(txs) || !txs.length) return [];

    const stats = new Map();
    for (const tx of txs) {
      const w = tx?.feePayer;
      if (!w || w.length < 32 || w.length > 48) continue;
      if (!(tx.tokenTransfers || []).length) continue; // not a trade
      if (!stats.has(w)) stats.set(w, { count: 0, solVolume: 0 });
      const st = stats.get(w);
      st.count++;
      const nativeChange = (tx.accountData || []).find((a) => a.account === w)?.nativeBalanceChange || 0;
      st.solVolume += Math.abs(nativeChange) / 1e9;
    }

    // Filter out obvious HFT spam (>8 swaps in a single 50-tx window) and dust (<0.3 SOL total volume)
    return [...stats.entries()]
      .filter(([, st]) => st.count <= 8 && st.solVolume >= 0.3)
      .sort((a, b) => b[1].solVolume - a[1].solVolume)
      .slice(0, maxCount)
      .map(([w]) => w);
  });
}

/** Newest signature of an address (1 RPC credit): lets callers skip a 100-credit history fetch when nothing changed. */
async function getLatestSignature(address, apiKey) {
  const r = await heliusRpc(apiKey, 'getSignaturesForAddress', [address, { limit: 1 }]);
  return r?.result?.[0]?.signature || null;
}

module.exports = {
  getLatestSignature,
  getDexHealth,
  getDexCandidateMints,
  getDexTokensBatch,
  peekDexPairs,
  sanitizeDexPair,
  effectivePairLiqUsd,
  getGeckoPools,
  getGeckoSolanaPools,
  getGeckoOhlcv,
  getGeckoPoolTrades,
  getRugCheckReport,
  getBscSecurityReport,
  getEvmSecurityReport,
  getTokenSecurityReport,
  getHeliusWalletSwaps,
  getHeliusWalletFunding,
  getHeliusTopHolders,
  getHeliusPoolEarlyTraders
};
