# M5 validation — 2026-12-25

Scope: QL-023–QL-026 on published `feat/m5-implementation`, based on merged M4
`40aabed`. Accepted ADR 0012 precedes implementation. All nine [hosted CI checks](https://github.com/Shellghostt/QueueLens/actions/runs/51676513194)
passed at `51146a8`: Windows/Linux/macOS build/race tests, PostgreSQL/Redis integration,
container, SDK overhead/audit, frontend, lint and vulnerability scan. M5 remains unmerged.

## Implemented checks

- `go test -count=1 ./...` and `go test -race -count=1 -timeout=120s -v ./...`
  passed natively with real isolated PostgreSQL, Redis and BullMQ fixtures, both
  SDKs, migration/backfill and the existing lifecycle/dashboard suites.
- M5 targeted race tests cover weighted percentiles (100 fast + one slow sample
  gives weighted p99=10ms), zero/missing samples, duplicate identities, late
  correction bucket moves, 128-attempt backfill, pre-prune rollup, rollback and
  restart, persisted alert ticks, rule version conflicts and immutable history.
- Alert cases cover depth hold windows, distinct-tick idempotence, missing/stale
  evidence, failure/p99 minimum samples, missing workers, known-clear resolution,
  same-window rebreach suppression, missing next-hour evidence and stalled-history
  pruning without a false resolution. Analytics succeeds after dropping raw storage.
- Notification tests cover owned TLS end-to-end outbox delivery, disabled channel,
  no redirects, bounded cancellation, stable idempotency keys, lease expiry/reclaim,
  stale-token fencing, five-attempt exhaustion and firing-before-resolution order.
  No external notification was sent.
- Authentication/input cases cover unauthenticated admin reads, strict parameter
  and JSON bounds, safe fixed errors, optimistic PATCH, analytics config bounds/aliases/private errors, read-only browser sessions,
  origin/expiry/logout isolation and public-vs-private Prometheus labels.
- `go vet ./...`, `golangci-lint run ./...` (zero issues), and
  `govulncheck -test ./...` (no vulnerabilities) passed with Go 1.26.12.
- Frontend lint/types, **16 Vitest tests**, MemGuard (15 files, zero findings),
  production build and asset credential/source-map checks passed. A clean `npm ci`
  passed. Web, TypeScript SDK and BullMQ fixture npm audits report zero vulnerabilities.
- Linux Go and TypeScript million-job overhead gates and native real-PostgreSQL
  1,000-event storage benchmarks passed unchanged. See [measurements](../benchmarks/m5-analytics.md).
- Container build and `tests/container/smoke.sh queuelens:m5-local` passed: nonroot
  read-only runtime, real migration/polling/projection/rollup wiring, rule evaluation,
  disabled notifications, browser GET-only analytics/history/rules, private queue
  metrics, logout and graceful shutdown. Synthetic task-owned containers were used.

The opt-in SDK overhead and M5 query tests skip in the ordinary race suite and
were run separately. Existing M3/M4 long-running benchmarks also skip by default;
both were then run explicitly on the disk-backed fixture and passed.

The repeated 60-second M3 lifecycle/load regression passed on the disk-backed
fixture: 300,000 events accepted/persisted/projected into 100,000 runs at
4,999.97 events/s; HTTP p50/p99 4.440/9.034ms, peak live heap 5,206,656 bytes,
peak 12 goroutines, projection lag 0.201s and final drain 0.339s. This preserved
M3 harness does not start the M5 rollup worker; concurrent rollup work is covered
by the separate M5 query test, not claimed for this load result.

## Limits and diagnosed failures

The initial optional M3/M4 regression attempt filled the test database's 1GiB
tmpfs and PostgreSQL stopped with `No space left on device`. It did not establish
a product failure or a passing benchmark. Subsequent large regressions use a fresh
task-owned disk-backed anonymous database volume; no user volume was reset.

The browser runtime returned `Trusted RPC service is not configured: browser`
before connection. No M5 visual, responsive-render or real-browser heap result
is claimed. The implemented UI is covered by deterministic client/component tests,
the production build and packaged browser API checks. M4 screenshots remain labeled M4.

The first end-to-end notification test expected `firing`; the actual documented
transition is `fired`. The assertion was corrected and passed under the race detector.
Two staticcheck selector simplifications were fixed without changing behavior.
`npm audit` identified cross-spawn/minimatch transitive advisories; the lockfile
was patched, reinstalled and audited clean. Go/native container patch pins are
1.26.12. No overhead, query, or payload budget was relaxed.

## Local handoff

Review [ADR 0012](../adr/0012-m5-rollups-and-alerts.md), migration 0005,
[OpenAPI](../../api/openapi.yaml) and the [usage guide](../guides/analytics-alerts.md).
The source publication and CI gates passed. No pull request, merge or release
was performed for M5. Multi-instance coordination and the Asynq adapter remain M6.

The M4 regression also passed: 100 queues, 100,000 jobs, 300,000 attempts over
30 days; 252 valid browser-session HTTP reads, zero failed/unavailable/unknown-lag
responses, 2,871 concurrent events accepted and projected, five maintenance batches
and all 20 expired runs pruned. Worst route p95 was overview at 93.145ms, below
300ms. The separate 500,001-terminal-row work-limit regression passed.
Raw samples and plans: [regression results](../benchmarks/m5-regression-results.json).

All task-owned PostgreSQL/Redis containers and their disposable storage were
removed after validation. User infrastructure and data were not reset.

## Publication evidence

The user authorized pushing M5. Source `51146a8` was pushed to GitHub and all nine
[jobs](https://github.com/Shellghostt/QueueLens/actions/runs/51676513194) passed. The hosted 72,000-row / 100-queue / 720-hour analytics
benchmark returned 100 valid full responses: p50 4.045ms, p95 **4.770ms**, max
6.389ms, with 33 completed concurrent write/project/rollup/maintenance cycles.
Post-GC live heap was 1,081,688 to 1,163,304 bytes and goroutines 4 to 5.
The unchanged p95 gate is <300ms. These hosted values are separate from the local
measurements above. This subsequent commit updates documentation only.
