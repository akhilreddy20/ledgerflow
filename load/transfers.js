/**
 * k6 load test: concurrent wallet-to-wallet transfers through the ledger.
 *
 *   k6 run load/transfers.js                                   # 300 TPS for 60s (laptop-safe default)
 *   k6 run -e RATE=800 -e DURATION=60s load/transfers.js       # push harder
 *   k6 run -e MODE=ramp -e RATE=1500 load/transfers.js         # ramp 50 -> RATE to find the knee
 *   k6 run --summary-export docs/evidence/k6-transfers.json load/transfers.js   # machine-readable result
 *
 * VUs are capped (MAX_VUS, default 2 x RATE, max 600). When the system cannot keep up, k6 reports
 * dropped_iterations instead of stacking up thousands of queued requests with 30s latencies - the
 * achieved rate is then your real capacity.
 *
 * After the run, teardown() calls /admin/invariants and FAILS the test if the books do not balance.
 */
import http from 'k6/http';
import { check, fail } from 'k6';
import { Counter } from 'k6/metrics';
import exec from 'k6/execution';
import { sleep } from 'k6';

const LEDGER = __ENV.LEDGER_URL || 'http://localhost:3001';
const RATE = Number(__ENV.RATE || 300);
const ACCOUNTS = Number(__ENV.ACCOUNTS || 200);
const DURATION = __ENV.DURATION || '60s';
const MAX_VUS = Number(__ENV.MAX_VUS || Math.min(600, RATE * 2));
const insufficient = new Counter('insufficient_funds');

const scenario =
  __ENV.MODE === 'ramp'
    ? {
        executor: 'ramping-arrival-rate',
        startRate: 50,
        timeUnit: '1s',
        preAllocatedVUs: Math.min(100, MAX_VUS),
        maxVUs: MAX_VUS,
        stages: [{ target: RATE, duration: __ENV.DURATION || '2m' }],
      }
    : {
        executor: 'constant-arrival-rate',
        rate: RATE,
        timeUnit: '1s',
        duration: DURATION,
        preAllocatedVUs: Math.min(100, MAX_VUS),
        maxVUs: MAX_VUS,
      };

export const options = {
  // include p(99) in the printed summary and in --summary-export JSON
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  setupTimeout: '180s',
  scenarios: { transfers: scenario },
  thresholds: {
    'http_req_duration{name:transfer}': [`p(99)<${__ENV.P99_MS || 150}`],
    'http_req_failed{name:transfer}': ['rate<0.01'],
    checks: ['rate>0.99'],
  },
};

const json = { headers: { 'Content-Type': 'application/json' } };

/** `docker compose up -d` returns before the services finish booting (migrations, Kafka). Wait for /ready. */
function waitForReady(urls) {
  for (const url of urls) {
    let ok = false;
    for (let i = 0; i < 60 && !ok; i++) {
      ok = http.get(`${url}/ready`, { timeout: '2s', tags: { name: 'ready' } }).status === 200;
      if (!ok) sleep(1);
    }
    if (!ok) fail(`${url} not ready after 60s - check: docker compose ps`);
  }
}

export function setup() {
  waitForReady([LEDGER]);
  const ids = [];
  for (let i = 0; i < ACCOUNTS; i++) {
    const res = http.post(`${LEDGER}/accounts`, JSON.stringify({ name: `k6-${i}` }), json);
    if (res.status !== 201) fail(`account create failed: ${res.status} ${res.body}`);
    const id = res.json('id');
    const dep = http.post(`${LEDGER}/accounts/${id}/deposits`, JSON.stringify({ amount: 10_000_000 }), {
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `k6-seed-${id}` },
    });
    if (dep.status !== 201) fail(`deposit failed: ${dep.status} ${dep.body}`);
    ids.push(id);
  }
  return { ids };
}

export default function (data) {
  const ids = data.ids;
  const from = ids[Math.floor(Math.random() * ids.length)];
  let to = ids[Math.floor(Math.random() * ids.length)];
  if (to === from) to = ids[(ids.indexOf(from) + 1) % ids.length];
  const key = `k6-${exec.scenario.iterationInTest}-${Date.now()}`;
  const res = http.post(
    `${LEDGER}/transfers`,
    JSON.stringify({ fromAccountId: from, toAccountId: to, amount: 1 + Math.floor(Math.random() * 5000) }),
    { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key }, tags: { name: 'transfer' }, timeout: '10s' },
  );
  if (res.status === 422) insufficient.add(1);
  check(res, { 'transfer accepted (201) or business-rejected (422)': (r) => r.status === 201 || r.status === 422 });
}

export function teardown() {
  const res = http.get(`${LEDGER}/admin/invariants`);
  const report = res.json();
  console.log(`Invariants: ${JSON.stringify(report, null, 2)}`);
  if (!report.ok) fail('LEDGER INVARIANTS VIOLATED - balance drift detected');
}
