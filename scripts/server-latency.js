#!/usr/bin/env node
/**
 * Server-side latency for one route, from the ledger's Prometheus histogram (GET /metrics).
 * Compare it with k6's client-side numbers: if the server is fast but k6 is slow, the time is spent
 * outside the service (Docker Desktop port forwarding, k6 itself, host CPU) - not in Node or Postgres.
 *
 *   docker compose restart ledger        # histograms count since process start: reset before a run
 *   k6 run -e RATE=200 load/transfers.js
 *   node scripts/server-latency.js       # defaults: POST /transfers on http://localhost:3001
 *   node scripts/server-latency.js --route /accounts/:id/deposits
 */
const args = process.argv.slice(2);
const arg = (n, d) => (args.includes(`--${n}`) ? args[args.indexOf(`--${n}`) + 1] : d);
const url = arg('url', process.env.LEDGER_URL ?? 'http://localhost:3001');
const route = arg('route', '/transfers');
const method = arg('method', 'POST');

const parseLabels = (s) => Object.fromEntries([...s.matchAll(/(\w+)="([^"]*)"/g)].map((m) => [m[1], m[2]]));

fetch(`${url}/metrics`)
  .then((r) => r.text())
  .then((text) => {
    const buckets = new Map();
    let count = 0;
    let sum = 0;
    for (const line of text.split('\n')) {
      const m = line.match(/^http_request_duration_seconds_(bucket|sum|count)\{([^}]*)\} ([\d.eE+-]+)$/);
      if (!m) continue;
      const l = parseLabels(m[2]);
      if (l.route !== route || l.method !== method) continue;
      const v = Number(m[3]);
      if (m[1] === 'bucket') buckets.set(l.le, (buckets.get(l.le) ?? 0) + v);
      else if (m[1] === 'sum') sum += v;
      else count += v;
    }
    if (!count) {
      console.log(`No samples for ${method} ${route} at ${url}/metrics`);
      process.exit(1);
    }
    const sorted = [...buckets.entries()]
      .map(([le, c]) => [le === '+Inf' ? Infinity : Number(le), c])
      .sort((a, b) => a[0] - b[0]);
    const q = (p) => {
      const target = p * count;
      let prevLe = 0;
      let prevC = 0;
      for (const [le, c] of sorted) {
        if (c >= target) {
          if (le === Infinity) return `> ${prevLe * 1000} ms`;
          const frac = c === prevC ? 1 : (target - prevC) / (c - prevC);
          return `~${Math.round((prevLe + (le - prevLe) * frac) * 1000)} ms`;
        }
        prevLe = le;
        prevC = c;
      }
    };
    console.log(`${method} ${route}: ${count} requests, mean ${((sum / count) * 1000).toFixed(1)} ms (server side)`);
    console.log(`p50 ${q(0.5)}   p95 ${q(0.95)}   p99 ${q(0.99)}   (estimated from histogram buckets)`);
    const under150 = sorted.find(([le]) => le === 0.15)?.[1];
    if (under150 !== undefined) console.log(`${((under150 / count) * 100).toFixed(2)}% of requests finished within 150 ms`);
  })
  .catch((e) => {
    console.error(`Could not read ${url}/metrics: ${e.message}`);
    process.exit(1);
  });
