# Evidence

Captured output from real runs. Re-capture after any change with:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/capture-evidence.ps1            # Windows (writes UTF-8)
```
```bash
make evidence                                                                     # macOS / Linux
```

## Status of the files here

| File | Run | Result |
|---|---|---|
| `unit.txt` | `npm test`, 2026-10-25 | ✔ 13/13 passed (the suite now has 15 tests: re-capture) |
| `e2e-chaos.txt` | `npm run e2e -- --chaos`, 2026-10-25 | ✘ 5 checks failed. Payments was running with the default 5-minute saga timeout, so the outage case could not finish in time, and the slow-PSP case waited behind a backlog of earlier in-flight payments that the old recovery job worked one at a time. Both are fixed: `e2e --chaos` now checks the timers first (use `docker-compose.chaos.yml`), and recovery runs 8 in parallel without overlapping passes. **Re-run.** |
| `k6-transfers.txt` | `k6 run -e RATE=500 -e DURATION=30s`, 2026-10-25 | ✘ Thresholds failed: ~72 TPS achieved, p99 29.8 s, 1.2% errors, 11,797 dropped iterations. ✔ Invariants: zero drift. The run was overloaded (tracing on, 1,000 VUs). See `docs/LOAD_TESTING.md` → *Reading a collapsed run*. **Not usable as a resume number. Re-run with the perf profile.** |

Only put numbers on the resume from a run whose thresholds passed, and keep that run's file here.
