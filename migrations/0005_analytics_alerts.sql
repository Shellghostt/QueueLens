-- Compact dirty markers support bounded backfill and correction, not raw rescans.
ALTER TABLE job_attempts
    ADD COLUMN analytics_pending boolean NOT NULL DEFAULT true,
    ADD COLUMN analytics_contribution jsonb NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE job_attempts ADD CONSTRAINT analytics_contribution_shape
    CHECK (jsonb_typeof(analytics_contribution)='array' AND jsonb_array_length(analytics_contribution)<=2);
CREATE INDEX job_attempts_analytics_pending ON job_attempts (queue,job_id,attempt) WHERE analytics_pending;

CREATE TABLE metrics_hourly (
    queue text NOT NULL,
    bucket timestamptz NOT NULL CHECK (bucket=date_trunc('hour',bucket,'UTC')),
    enqueued bigint NOT NULL CHECK (enqueued BETWEEN 0 AND 9007199254740991),
    completed bigint NOT NULL CHECK (completed BETWEEN 0 AND 9007199254740991),
    failed bigint NOT NULL CHECK (failed BETWEEN 0 AND 9007199254740991),
    conflicting bigint NOT NULL CHECK (conflicting BETWEEN 0 AND 9007199254740991),
    missing_duration bigint NOT NULL CHECK (missing_duration BETWEEN 0 AND completed),
    histogram bigint[] NOT NULL CHECK (array_ndims(histogram)=1 AND array_length(histogram,1)=864
        AND array_position(histogram,NULL) IS NULL AND 0<=ALL(histogram) AND 9007199254740991>=ALL(histogram)),
    duration_count bigint NOT NULL CHECK (duration_count>=0 AND duration_count+missing_duration=completed),
    p50_ms integer CHECK(p50_ms>=0),
    p95_ms integer CHECK(p95_ms>=0),
    p99_ms integer CHECK(p99_ms>=0),
    updated_at timestamptz NOT NULL,
    CHECK ((duration_count=0 AND p50_ms IS NULL AND p95_ms IS NULL AND p99_ms IS NULL)
        OR (duration_count>0 AND p50_ms IS NOT NULL AND p95_ms IS NOT NULL AND p99_ms IS NOT NULL)),
    PRIMARY KEY(queue,bucket)
);
CREATE INDEX metrics_hourly_expiry ON metrics_hourly(bucket);
CREATE TABLE analytics_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    last_batch_at timestamptz,
    last_cleanup_at timestamptz
);
INSERT INTO analytics_state(singleton) VALUES(true);
CREATE TABLE analytics_queue_state (
    queue text PRIMARY KEY,
    last_stalled_prune_at timestamptz NOT NULL
);
CREATE INDEX analytics_queue_state_expiry ON analytics_queue_state(last_stalled_prune_at);

CREATE TABLE alert_rules (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL CHECK(octet_length(name) BETWEEN 1 AND 128),
    kind text NOT NULL CHECK(kind IN ('queue_depth','failure_rate','p99_latency','stalled_jobs','worker_down')),
    queue text NOT NULL DEFAULT '' CHECK(octet_length(queue)<=256),
    worker_id text NOT NULL DEFAULT '' CHECK(octet_length(worker_id)<=128),
    threshold double precision NOT NULL CHECK(threshold>=0 AND threshold<'Infinity'::double precision),
    window_s integer NOT NULL CHECK(window_s BETWEEN 10 AND 86400),
    enabled boolean NOT NULL DEFAULT true,
    version bigint NOT NULL DEFAULT 1 CHECK(version>0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE alerts_fired (
    id bigserial PRIMARY KEY,
    rule_id uuid NOT NULL REFERENCES alert_rules(id),
    queue text NOT NULL DEFAULT '',
    window_start timestamptz NOT NULL,
    fired_at timestamptz NOT NULL,
    resolved_at timestamptz,
    value double precision NOT NULL,
    rule_payload jsonb NOT NULL,
    UNIQUE(rule_id,window_start)
);
CREATE INDEX alerts_fired_page ON alerts_fired(id DESC);
CREATE INDEX alerts_fired_queue_page ON alerts_fired(queue,id DESC);
CREATE INDEX alerts_fired_expiry ON alerts_fired(resolved_at) WHERE resolved_at IS NOT NULL;
CREATE TABLE alert_state (
    rule_id uuid PRIMARY KEY REFERENCES alert_rules(id),
    last_tick timestamptz,
    pending_since timestamptz,
    active_id bigint
);
CREATE TABLE alert_notifications (
    id bigserial PRIMARY KEY,
    alert_id bigint NOT NULL REFERENCES alerts_fired(id) ON DELETE CASCADE,
    transition text NOT NULL CHECK(transition IN ('fired','resolved')),
    at timestamptz NOT NULL,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','delivered','failed','disabled')),
    attempts smallint NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 5),
    next_attempt timestamptz NOT NULL,
    lease_token text,
    lease_until timestamptz,
    CHECK ((lease_token IS NULL)=(lease_until IS NULL)),
    UNIQUE(alert_id,transition)
);
CREATE INDEX alert_notifications_due ON alert_notifications(next_attempt,id) WHERE status='pending';
CREATE INDEX alert_notifications_order ON alert_notifications(alert_id,id) WHERE status='pending';
