# ADR 0012 — Bounded rollups, alerts and notification delivery

- Status: accepted before M5 code
- Date: 2026-12-25
- Extends ADR 0011; preserves protocol, SDK, ingest and M3/M4 evidence semantics
- Supersedes ADR 0003's Go patch pin only: use Go 1.26.12, language floor unchanged

M4 is merged through PR #5 at `40aabed`. M5 implements QL-023–QL-026. No adapter,
multi-tenant service, job execution, SDK hot-path change or release is included.

## Rollup identity and corrections

Migration 0005 adds hourly rollups and a bounded dirty/contribution cache on compact attempts.
The projector marks changed attempts dirty in the same transaction as their selected outcomes.
A separate bounded worker, under the existing folder lock, subtracts the previously counted
contribution and adds the newly selected contribution atomically with its processing marker.
Upgrade backfill uses that same worker. No raw partition is scanned by an analytics request.

Each attempt contributes its first observed enqueue, and its selected completed/failed outcome,
at supplied UTC event times. These are observed retained attempts, not complete production-job
counts or all broker failures. Superseded retry failures are not terminal outcomes. Corrections
can move buckets, adjust counts and replace durations without double counting. Missing/ambiguous
duration remains unknown. Only supplied selected-completion durations without terminal-conflict
or possible-reuse evidence enter the histogram. Counts disclose conflicts and missing durations.

Use a mergeable fixed 864-bin integer histogram: 0–63 ms are exact; larger values use 32 bins per
power-of-two interval through protocol maximum 2,147,483,647 ms. Nearest-rank p50/p95/p99 use bin
upper bounds, with less than 3.125% relative overestimate above the exact range. Merge counts,
never hourly percentile values. Document approximation and sample coverage in API/UI.

The worker processes at most 128 attempts per transaction. JSON/SQL work, counters and histogram
shape are bounded and validated; negative counts/overflow fail closed. Pruning first rolls up its
pending cohort, then deletes only processed compact attempts. Historical aggregates survive raw/
attempt pruning. Rollup retention defaults to 400 days, cleaned in bounded batches. Missing or
expired aggregate rows are not subtracted as if they still existed after retention changes.
Unobserved buckets are gaps, not proof of zero activity. Backlog is explicit and prevents a
complete analytics verdict; best-effort telemetry is never promoted to complete job history.

## Queries and dashboard

Add authenticated `/v1/metrics/timeseries`, with exact queue, UTC hour-aligned half-open bounds,
1h/6h/24h steps, at most 30 days/744 points and a 250 ms database deadline. Default ends at the
last closed hour. Reads use indexed rollups plus bounded compact-pending metadata. Stored hourly
quantiles support cheap 1h series; coarser series merge histograms. No raw scan or percentile-of-
percentiles shortcut is permitted. Keep existing M4 rate views compatible.

Expose read-only analytics, alert rules and alert history through browser sessions. Rule mutation
remains bearer-admin only; never put the admin token in the browser. Dashboard polling retains
M4 request cancellation, bounded pages, stale-data handling and teardown. Measure p95 <300 ms
for 30-day hourly analytics without relaxing the gate.

## Rules and state machine

Add bounded rule/history APIs for queue_depth, failure_rate, p99_latency, stalled_jobs and
worker_down. Names/scopes, finite thresholds, windows and list sizes are validated. At most 100
rules; lists cap at 200. Mutations are authenticated and transactional; immutable history retains
the firing rule definition. Disabling/editing resolves an active episode and resets pending state.

Evaluate on distinct five-second UTC ticks. Live gauges require a continuous observed breach for
their configured 10s–24h window; evaluation gaps reset pending state. Failure/latency rules use
closed-hour rollup windows (1–24 whole hours), at least two source samples and two distinct ticks.
Stale broker data, unknown workers, rollup backlog, absent/insufficient samples, query failures
and missing duration are unknown: they neither fire nor falsely resolve an active alert.

Persist pending, active and last-evaluated state. A unique `(rule_id, window_start)` history key
permits at most one firing per aligned window; repeated/older ticks do nothing. Active episodes
remain active across windows without reminders. A known clear condition resolves automatically.
Rebreach within an already-fired window waits for a new window. This is observation-based policy,
not proof of job/worker death. Explicit stalled counts and worker receipt age use bounded compact
indexed reads, never raw history scans.

## Notifications and metrics

Write one durable outbox record per fired/resolved transition in the same transaction. A leased,
fenced worker performs HTTPS webhook delivery outside database transactions, with a three-second
timeout, no redirects, bounded responses and at most five attempts. Destination and optional bearer
credential come only from server configuration, never a rule or browser. Payloads omit raw errors,
job payloads and credentials. Stable idempotency keys support receiver deduplication; delivery is
at least once, never claimed exactly once. With no destination, history records disabled delivery.
Tests use owned local TLS receivers; no external notification is sent during development.

Preserve unauthenticated operational counters. Add queue depth, rollup failure fraction and the
existing bounded projection-lag evidence to authenticated Prometheus scrapes only, with bounded
queue cardinality and explicit availability/staleness. Escape labels. Read-only browser sessions
cannot obtain scrape authority or mutate rules. Unknown/stale gauges are omitted, not exported as
zero. Existing bounded operational lag sampling remains separate from rollup-only analytics reads.

## Verification

Before status claims: run native tests/race/lint, real PostgreSQL/Redis and BullMQ integration,
upgrade/backfill/correction/prune/crash tests, webhook lease/retry/cancellation/TLS tests, API/auth/
OpenAPI checks, frontend lifecycle tests/build/static/audit and container smoke. Record real
30-day query plans/latency and finite Go resource observations. Preserve SDK/protocol/overhead
budgets; remeasure relevant ingest/storage workloads. Small commits remain local until publication
is requested. Hosted CI, actual external notifications, release and merge remain separate evidence.
