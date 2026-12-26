# Load testing

## What to measure

| Test | Command | What it proves |
|---|---|---|
| Ledger transfers (sync) | `k6 run load/transfers.js` (300 TPS default; `-e MODE=ramp -e RATE=1500` to find the knee) | Raw ledger write throughput and latency under row-lock contention; **zero drift** (teardown runs the invariant check and fails the run if the books don't balance) |
| Payment saga (async) | `k6 run -e RATE=200 load/payments.js` | API acceptance latency; end-to-end saga throughput (watch the Grafana *Payment saga transitions* panel and `GET :3002/admin/stats`) |

## Procedure

1. Use a fresh stack in the **perf profile** (tracing off):
   ```bash
   docker compose down -v
   docker compose -f docker-compose.yml -f docker-compose.perf.yml up -d --build
   docker compose stop kafka-ui grafana jaeger     # optional on a laptop: frees CPU and RAM
   ```
2. Give Docker enough resources. On Windows with WSL2, Docker gets at most the memory set in `%UserProfile%\.wslconfig` (`[wsl2]` → `memory=8GB`, `processors=4`). Kafka and Kafka UI are JVMs and take a lot of it.
3. Warm up: `k6 run -e RATE=100 -e DURATION=20s load/transfers.js`.
4. Find the knee: `k6 run -e MODE=ramp -e RATE=1500 -e DURATION=2m load/transfers.js`, then watch where p99 jumps and `dropped_iterations` starts.
5. Confirm a stable rate just below the knee: `k6 run -e RATE=<that rate> --summary-export docs/evidence/k6-transfers.json load/transfers.js`. Keep the one where p99 stays under your target and `http_req_failed` is under 1%.
6. After every run, `npm run invariants` must print *Books balance: zero drift.*

## Reading a collapsed run (what happened on the first Windows run)

The first captured run (`docs/evidence/k6-transfers.txt`) targeted 500 TPS with up to 1,000 VUs on Docker Desktop with tracing on. It achieved about **72 TPS, p99 29.8 s, 1.2% errors and 11,797 dropped iterations**. The books still balanced, so correctness held, but the system was overloaded from the first seconds.

When the target rate is above capacity, an open-model test keeps adding VUs. Each new request queues for one of the 30 DB connections, latency grows to tens of seconds, and requests that wait longer than the pool's 5 s connection timeout fail. Those numbers measure the queue, not the service. The scripts now cap VUs (2 × rate, at most 600) and time requests out at 10 s, so an overloaded run shows up as `dropped_iterations` while latency stays meaningful. Then lower the rate until the run is clean; that rate is your capacity.

Likely reasons it was this low on that machine, in order of what to try:
1. OpenTelemetry tracing on every request: use the perf profile.
2. Everything (Postgres, Kafka, Jaeger, Grafana, Prometheus, Kafka UI, 4 services, k6 with 1,000 VUs) competing for the WSL2 VM's CPU and memory: stop the extras and raise the WSL limits.
3. A single Node process for the ledger: see lever 2 below.

## Tuning levers (in order of impact)

1. **Run on your host, not in Docker Desktop's VM.** Start the infra with Docker and the services with `npm run start:*` (see the README).
2. **Run several ledger instances.** Node is single-threaded. In compose: `docker compose up -d --scale ledger=3` (remove the fixed host port first and put a load balancer in front), or run 3 instances on your host on ports 3001, 3011 and 3021.
3. **Connection pool:** `DB_POOL_SIZE` (default 30 for the ledger). Too small and requests queue; too large and Postgres thrashes. Keep the total across replicas under `max_connections` (300 in compose).
4. **More accounts:** `-e ACCOUNTS=1000` reduces lock contention. Testing with *fewer* accounts is the realistic hot-account worst case; report both.
5. **Postgres:** `synchronous_commit=off` is **not** acceptable for a ledger. Don't use it to inflate numbers.

## Reference baseline (from development, not k6)

These came from a quick Node load generator in a **2-vCPU cloud sandbox**, where Postgres, Redis, the Kafka-compatible broker, all four services *and* the load generator shared the same 2 cores. They are not resume numbers. They show that the system is correct under load and give you a floor to compare against:

| Concurrency | Achieved TPS | p50 | p95 | p99 | Errors | Invariants |
|---|---|---|---|---|---|---|
| 16 | ~405 | 38 ms | 62 ms | 75 ms | 0 | ✔ zero drift |
| 64 (CPU saturated) | ~380 | 161 ms | 248 ms | 314 ms | 0 | ✔ zero drift |

On a laptop with 8+ cores, with the services on the host and 2-3 ledger instances, expect several times this. **Measure it with k6 and record it below.**

## Results (fill in with YOUR runs)

| Date | Machine | Setup | Rate target | Achieved TPS | p95 | p99 | Errors | Drift |
|---|---|---|---|---|---|---|---|---|
| 2026-12-26 | Windows laptop, Docker Desktop | compose perf profile, 1 ledger, 200 accounts | 300 | ~270 (3% dropped) | 1.06 s | > 150 ms (failed) | 0% | ✔ |
| 2026-12-26 | same | same, k6 on host | 200 | ~189 (11 dropped) | 92 ms | 409 ms (server side ~398 ms; 97.1% < 150 ms) | 0% | ✔ (68,879 txns) |
| | | host, 3 ledgers | 1500 | | | | | ✔ |

Write the resume numbers from this table, not from the template. A defensible number such as "800 TPS at p99 95 ms on a laptop, with the bottleneck being lock contention on 200 accounts" is better than an inflated one you can't explain.

## Finding: the tail is inside the stack, not Windows port forwarding

At 200 TPS the server's own histogram (`node scripts/server-latency.js`) shows p99 ~398 ms against k6's 409 ms, so the stalls happen inside ledger/Postgres. The median is 8 ms and p95 92 ms; a minority of requests wait hundreds of ms. Most likely cause on Docker Desktop: commit (fsync) latency spikes on the WSL2 virtual disk, amplified because a stalled transaction holds its pool connection and row locks. Checked with the diagnosis profile (`docker-compose.diag.yml`, Postgres on a RAM disk, never a reportable number), same 200 TPS:

| Postgres storage | p50 | p95 | p99 (k6) | p99 (server) | < 150 ms (server) | dropped |
|---|---|---|---|---|---|---|
| WSL2 disk (normal) | 8.2 ms | 92 ms | 409 ms (another run: ~1.0 s) | ~398 ms | 97.1% | 11 |
| RAM disk (diagnosis) | 7.1 ms | 75 ms | 202 ms | ~182 ms | 98.7% | 0 |

So disk commit latency causes roughly half of the tail and all of the run-to-run variance. The remaining ~200 ms p99 at only ~20 concurrent requests points at CPU scheduling on a laptop where k6, Postgres, Kafka and four Node services share the same WSL2 VM (and Node GC pauses), not at lock contention or pool exhaustion. On dedicated hardware (separate load generator, Postgres on local NVMe) both causes shrink; that is the honest interview answer.

## Reading the k6 output

```
http_req_duration{name:transfer}...: avg=12ms  p(95)=38ms  p(99)=71ms
http_reqs..........................: 89912  1498.5/s     <- achieved TPS
dropped_iterations.................: 0                   <- >0 means the target rate was not reached
insufficient_funds.................: 41                  <- expected business rejections (422)
```
