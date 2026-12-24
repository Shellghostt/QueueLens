# M5 validation — 2026-12-25

Scope: QL-023–QL-026 on local `feat/m5-implementation`, based on merged M4
`40aabed`. Accepted ADR 0012 precedes implementation. The branch is not pushed;
hosted Windows/Linux/macOS CI and merge readiness remain pending publication.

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
Publication and hosted CI are the remaining release gates. No merge or release
was performed. Multi-instance coordination and the Asynq adapter remain M6.

The M4 regression also passed: 100 queues, 100,000 jobs, 300,000 attempts over
30 days; 252 valid browser-session HTTP reads, zero failed/unavailable/unknown-lag
responses, 2,871 concurrent events accepted and projected, five maintenance batches
and all 20 expired runs pruned. Worst route p95 was overview at 93.145ms, below
300ms. The separate 500,001-terminal-row work-limit regression passed.
Raw samples and plans: [regression results](../benchmarks/m5-regression-results.json).

All task-owned PostgreSQL/Redis containers and their disposable storage were
removed after validation. User infrastructure and data were not reset.
