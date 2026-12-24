# M5 analytics measurements — 2026-12-25

Synthetic measurements on published `feat/m5-implementation`; all nine source
[CI checks](https://github.com/Shellghostt/QueueLens/actions/runs/51676513194) passed at `51146a8`. No production-capacity claim. AMD Ryzen 5 5600H, 12 logical processors, native Windows
amd64 Go 1.26.12; Docker Desktop engine 29.9.2 hosts PostgreSQL 16.16 and Redis 7.2.
SDK overhead is measured separately in Linux Go 1.26.12 / Node 22.22.3 containers.
No SDK hot-path source changed.

## Thirty-day rollup query

`make m5-bench` seeds **72,000 real PostgreSQL hourly rows**, 100 queues × 720
hours. Each row contains 100 supplied synthetic duration observations: 95 at
10ms and five at 1000ms, giving p50/p95=10 and p99=1007ms (histogram upper bound).
It also contains two failures and asserts every returned point and sample count.

Five complete HTTP warmups precede 100 measured authenticated requests. Each
request returns all 720 hours for one queue through the actual API handler and
database; this measures serialization/handler/SQL, not remote network or a
browser render. The concurrent worker persists events, projects attempts, rolls
up and maintains history. Any worker failure or zero completed cycles fails.
The PostgreSQL plan must use `metrics_hourly_pkey`; raw event storage is excluded.

| Metric | Measured |
|---|---:|
| Complete HTTP p50 | 10.680 ms |
| Complete HTTP p95 | **22.506 ms** |
| Complete HTTP max | 27.586 ms |
| Unchanged p95 gate | **<300 ms** |
| Concurrent write/project/rollup/maintenance cycles | 24 |
| Post-GC live heap before / after | 1,246,688 / 1,322,088 bytes |
| Goroutines before / after worker join | 4 / 3 |

This final run used the fresh disk-backed anonymous database volume. It is a warm,
local measurement, not a cold-disk estimate. The resource envelope is +8MiB retained
heap and +2 goroutines after cleanup; the measured increase is 75,400 bytes, with
one fewer goroutine. The finite 100-request test does not establish absence of
every long-lived leak.

An earlier idle-background run passed at 20.814ms p95; a tmpfs run with real
concurrent writes passed at 18.955ms p95. The table above uses the final disk-backed
run. The benchmark is wired into the existing
PostgreSQL integration CI job; the hosted run passed as recorded below.

## Preserved storage and SDK budgets

| Workload | Measured | Unchanged budget |
|---|---:|---:|
| Provided-identity WriteBatch1000, 20 iterations | 37.839 ms/batch | <50 ms |
| Legacy WriteBatch1000, 20 iterations | 16.233 ms/batch | <50 ms |
| Go dead-collector SDK, 1,000,000 jobs, added p50 / p99 | 0.0101% / 0.8878% | <2% / <5% |
| TypeScript dead-collector SDK, 1,000,000 jobs, added p50 / p99 | 0.3223% / -1.3576% | <2% / <5% |
| TypeScript sampled bytes per successful default emit | 271.341 bytes | <512 bytes |

Negative added TypeScript p99 is measurement noise, not evidence that adding the
SDK makes jobs faster. Both dead collectors dropped exactly 1,010,000 observations
including warmup, without blocking jobs; buffers were empty after close.
The five-minute M1 offered-load run was not repeated for this milestone.

The unchanged M3 sixty-second regression passed separately on the disk-backed
fixture: 300,000 events, 100,000 projected runs, 4,999.97 events/s, HTTP
p50/p99 4.440/9.034ms, peak live heap 5,206,656 bytes, 12 peak goroutines,
0.201s peak sampled lag and 0.339s drain. The M3 harness does not start M5 rollups;
its result is a projection/retention regression, not a full-system capacity claim.

Raw logs are retained locally under `D:\Dev Repo\.codex-temp\queuelens-m5-*.log`.
The committed harness is authoritative for workload construction and assertions.

The repeated M4 thirty-day regression passed with 252 requests over 100 queues,
100,000 jobs and 300,000 attempts. Worst route p95 was overview 93.145ms;
queue detail 35.209ms, jobs 17.061ms, job 12.216ms, workers 10.099ms and queues
6.732ms. All 2,871 concurrent events persisted/projected; five maintenance batches
removed 20 expired runs. Zero read/write/availability/lag errors. The 500,001-row
metric work-limit test passed. [Raw results and plans](m5-regression-results.json)
also retain the M3 and SDK measurements above.

## Hosted CI

At source `51146a8`, the [integration job](https://github.com/Shellghostt/QueueLens/actions/runs/51676513194) passed the same analytics gate:
p50 4.045ms, p95 **4.770ms**, max 6.389ms over 100 full 720-hour responses after
five warmups, with 33 concurrent write/project/rollup/maintenance cycles.
Post-GC heap was 1,081,688 to 1,163,304 bytes; goroutines 4 to 5.
All nine CI jobs passed, including Windows/Linux/macOS builds/tests and SDK overhead.
Local and hosted timing differences do not establish a production latency estimate.
