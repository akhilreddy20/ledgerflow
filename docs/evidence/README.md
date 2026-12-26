# Evidence

Captured output from real runs. Re-capture after any change with:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/capture-evidence.ps1            # Windows (writes UTF-8)
```
```bash
make evidence                                                                     # macOS / Linux
```

## Status of the files here (captured 2026-12-26, Windows + Docker Desktop, perf profile)

| File | Run | Result |
|---|---|---|
| `unit.txt` | `npm test` | ✔ 15/15 passed |
| `e2e.txt` | `npm run e2e` | ✔ all checks passed (happy path, idempotent replay, decline + compensation, insufficient funds, slow PSP paid once, zero drift) |
| `e2e-chaos.txt` | `npm run e2e -- --chaos` | ✔ all checks passed: PSP outage → saga timeout after 6 PSP attempts → reconcile → compensation |
| `k6-transfers.txt` / `.json` | `k6 run -e RATE=300 -e DURATION=60s load/transfers.js` | ⚠ ~270 transfers/s achieved of 300 targeted (516 dropped iterations, 3%), **0 errors**, median 9.6 ms, p90 193 ms, p95 1.06 s; p99 threshold (150 ms) failed. Books: zero drift over 17,701 transactions. Not a clean run yet: find the rate where p99 holds. |
| (console, not saved) | `k6 run -e RATE=200 load/transfers.js` + `node scripts/server-latency.js` | ⚠ ~189 transfers/s, 0 errors, median 8.2 ms, **p95 92 ms**, p99 409 ms (server side p99 ~398 ms, 97.1% under 150 ms). Zero drift over 68,879 transactions. |
| (console, diagnosis only) | same 200 TPS with `docker-compose.diag.yml` (Postgres on RAM disk) | p95 75 ms, p99 202 ms (server ~182 ms, 98.7% < 150 ms), 0 dropped. Shows disk latency is about half of the tail. **Not a reportable number.** |
| `invariants.txt` | `npm run invariants` | ✔ zero drift |

Earlier captures (2026-10-25) were overloaded or ran against a stack that had not started (Redis port clash); they were replaced by the files above.

Only put numbers on the resume from a run whose thresholds passed, and keep that run's file here.
