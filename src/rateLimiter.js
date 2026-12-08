class RateLimiter {
  constructor(minIntervalMs) {
    this.minIntervalMs = minIntervalMs;
    this.lastRun = 0;
    this.queue = Promise.resolve();
  }

  schedule(fn) {
    const run = async () => {
      const now = Date.now();
      const wait = Math.max(0, this.lastRun + this.minIntervalMs - now);
      if (wait > 0) {
        await new Promise((r) => setTimeout(r, wait));
      }
      this.lastRun = Date.now();
      return fn();
    };
    const next = this.queue.then(run, run);
    this.queue = next.catch(() => {});
    return next;
  }
}

class TTLCache {
  constructor(maxEntries = 1000) {
    this.map = new Map();
    this.maxEntries = maxEntries;
  }

  get(key) {
    const entry = this.map.get(key);
    if (!entry) return undefined;
    if (Date.now() > entry.exp) {
      this.map.delete(key);
      return undefined;
    }
    return entry.val;
  }

  set(key, val, ttlMs) {
    if (this.map.size >= this.maxEntries) {
      const firstKey = this.map.keys().next().value;
      if (firstKey !== undefined) this.map.delete(firstKey);
    }
    this.map.set(key, { val, exp: Date.now() + ttlMs });
  }
}

function redactUrl(rawUrl) {
  return String(rawUrl || '')
    .replace(/([?&](?:api[-_]?key|token|key)=)[^&#\s]+/gi, '$1***')
    .replace(/(\/bot)\d+:[A-Za-z0-9_-]+/g, '$1***');
}

async function fetchJson(url, { headers = {}, timeoutMs = 12000, retries = 2 } = {}) {
  const safeUrl = redactUrl(url);
  let lastErr;
  for (let attempt = 0; attempt <= retries; attempt++) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      const res = await fetch(url, {
        headers: {
          'accept': 'application/json',
          'user-agent': 'SolanaRadarLocal/1.0',
          ...headers
        },
        signal: ctrl.signal
      });
      clearTimeout(timer);

      if (res.status === 429) {
        const retryAfter = Number(res.headers.get('retry-after') || 0);
        const backoff = retryAfter > 0 ? retryAfter * 1000 : 2500 * (attempt + 1);
        if (attempt < retries) {
          await new Promise((r) => setTimeout(r, Math.min(backoff, 10000)));
          continue;
        }
        throw new Error(`HTTP 429 rate limited: ${safeUrl}`);
      }

      if (!res.ok) {
        throw new Error(`HTTP ${res.status}: ${safeUrl}`);
      }
      return await res.json();
    } catch (err) {
      clearTimeout(timer);
      lastErr = err;
      if (attempt < retries) {
        await new Promise((r) => setTimeout(r, 900 * (attempt + 1)));
      }
    }
  }
  throw lastErr;
}

module.exports = {
  RateLimiter,
  TTLCache,
  fetchJson
};
