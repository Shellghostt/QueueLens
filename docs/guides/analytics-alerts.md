# Analytics and alerts

M5 is published on `feat/m5-implementation`, with all nine [CI checks](https://github.com/Shellghostt/QueueLens/actions/runs/51676513194)
passing at `51146a8`. It remains unmerged. M4 merged through PR #5 at `40aabed`.

## Read analytics

Use the dashboard **Analytics** view and enter an exact queue name, or request
`GET /v1/metrics/timeseries?queue=orders&step=1h` with the administrator bearer.
The default range is the last 24 closed UTC hours. Optional `from` and `to` must
be whole-hour timestamps, with an end-exclusive range of at most 30 days.
`step` accepts `1h`, `6h` or `24h`; `metric` optionally selects a scalar series.

Counts represent observed retained selected attempts. They are not all production
jobs, and superseded retry failures are excluded. Missing buckets are unknown,
not zeros. Pending compact-attempt corrections return `analytics_backlog` until
the background worker catches up. Browser polling pauses when hidden, replaces
pages, aborts on navigation and clears on session expiry.

Percentiles use supplied nonconflicting completion durations. Zero is a real
sample; absent durations remain unknown. Histograms merge actual sample counts.
Nearest-rank bin upper bounds are exact below 64ms and less than 3.125% high
above that. Coarse windows never average hourly percentiles. Late facts can
correct historical buckets. Raw/history cleanup retains already processed rollups.
Increasing retention cannot restore previously expired evidence.

## Configure rules

`GET /v1/alert-rules` lists at most 100 rules. Create with a bearer-authenticated
`POST /v1/alert-rules`, JSON such as:

```json
{"name":"Orders waiting","kind":"queue_depth","queue":"orders","threshold":100,"window_s":60,"enabled":true}
```

The returned `id` and `version` support optimistic edits:
`PATCH /v1/alert-rules?id=<uuid>` with `{"version":1,"enabled":false}`.
An edit resolves the old episode using its immutable firing rule and resets
pending state. The browser rule/history views are read-only; do not put the
administrator token in browser storage or frontend configuration.

| Kind | Value and evidence | Window |
|---|---|---|
| `queue_depth` | Fresh broker waiting/delayed/paused/prioritized depth | Hold above threshold for 10s–24h |
| `stalled_jobs` | Bounded retained explicit stalled run count | Hold above threshold for 10s–24h |
| `worker_down` | Receipt age for an observed `worker_id`; threshold 60s–24h | Hold for 10s–24h |
| `failure_rate` | Failed / (failed + completed) selected outcomes; threshold 0..1 | Last 1–24 closed whole hours |
| `p99_latency` | Weighted supplied completion-duration p99 in milliseconds | Last 1–24 closed whole hours |

Distinct five-second ticks prevent a single sample firing. Metric rules require
at least two eligible samples and complete observed hour coverage. Conflicts,
missing duration evidence, stale broker data and unknown workers cannot establish
a firing or clear condition. An open episode persists across windows without
reminders and resolves on a known clear. A rebreach in the same aligned rule
window cannot generate another episode. Stalled-row pruning cannot prove health;
an affected episode may require an explicit administrative rule change.

`GET /v1/alerts?status=active&limit=100` returns descending-ID history. Optional
exact `queue`, `status=all|active|resolved`, and `before=<next_before>` provide
bounded paging (max 200). Pages are live, not a cross-request snapshot. An open
episode during unknown evidence does not prove a current continuing breach.

## Deliver notifications

Set `QUEUELENS_ALERT_WEBHOOK_URL` to an owned HTTPS receiver and optionally
`QUEUELENS_ALERT_WEBHOOK_TOKEN` for its bearer credential. The global channel
accepts no rule-specific URL or credential. Without a URL, history explicitly
records notification delivery as `disabled`.

Delivery occurs outside database transactions, with a three-second deadline,
no redirects, a 30-second fenced lease and at most five attempts. A stable
`Idempotency-Key: queuelens-alert-<notification id>` identifies retries. A receiver
should deduplicate that key. Delivery is at least once: a crash after receipt
can repeat it. Per-episode firing precedes resolution while earlier delivery is
pending. Exhausted delivery is `failed`, never silently successful. Payloads
contain immutable rule/episode snapshots; receiver URLs, credentials and response
bodies are not echoed in delivery errors.

## Retention and Prometheus

`QUEUELENS_RETENTION_ROLLUP_DAYS` defaults to 400 and accepts 1..4000 whole days.
Raw/history policies remain independent. Cleanup is bounded and preserves pending
notification work. Existing `QUELENS_*` aliases remain supported.

`/metrics` retains public collector counters. An authenticated bearer scrape adds
queue depth, last closed-hour selected failure fraction and collector lag, with
availability gauges. Unknown values are omitted. Queue labels cap at 200 with an
explicit truncation flag. Broker set sizes are gauges, not monotonic counters.
The exporter is not a complete Go/process instrumentation suite.

See [OpenAPI](../../api/openapi.yaml), [ADR 0012](../adr/0012-m5-rollups-and-alerts.md),
[validation](../testing/m5-analytics.md) and [measurements](../benchmarks/m5-analytics.md).
