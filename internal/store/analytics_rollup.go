package store

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shellghostt/queuelens/internal/analytics"
	"github.com/shellghostt/queuelens/internal/lifecycle"
)

type hourKey struct {
	Queue string    `json:"queue"`
	At    time.Time `json:"bucket"`
}
type rollupAttempt struct {
	attemptKey
	Old, Next []analytics.Contribution
}

func (s *Store) RollupBatch(ctx context.Context, now time.Time) (int, error) {
	ctx, cancel, tx, err := s.begin(ctx, 15*time.Second)
	if err != nil {
		return 0, err
	}
	defer cancel()
	defer rollback(tx)
	if err = advisory(ctx, tx, "folder", false); err != nil {
		return 0, err
	}
	n, err := rollupPending(ctx, tx, now.UTC(), s.analyticsPolicy().Retention, analytics.BatchSize, false)
	if err != nil {
		return 0, err
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	return n, nil
}

// The retention cohort shares the existing 1,000-row cleanup bound; ordinary
// analytics transactions process at most 128. Both commit cache and totals together.
func rollupPending(ctx context.Context, tx pgx.Tx, now time.Time, retention time.Duration, limit int, pruning bool) (int, error) {
	join := ""
	if pruning {
		join = " JOIN ql_prune_jobs p ON a.queue=p.queue AND a.job_id=p.job_id"
	}
	rows, err := tx.Query(ctx, `SELECT a.queue,a.job_id,a.attempt,a.summary,a.analytics_contribution
		FROM job_attempts a`+join+` WHERE a.analytics_pending ORDER BY a.queue,a.job_id,a.attempt LIMIT $1 FOR UPDATE OF a`, limit)
	if err != nil {
		return 0, err
	}
	cutoff := now.Add(-retention).UTC().Truncate(time.Hour)
	attempts := make([]rollupAttempt, 0, limit)
	wanted := map[hourKey]bool{}
	for rows.Next() {
		var a rollupAttempt
		var body, old []byte
		if err = rows.Scan(&a.Queue, &a.JobID, &a.Attempt, &body, &old); err != nil {
			break
		}
		var summary lifecycle.Attempt
		if len(body) > 16384 || len(old) > 4096 {
			err = analytics.ErrInvalid
			break
		}
		if err = json.Unmarshal(body, &summary); err != nil {
			break
		}
		if err = json.Unmarshal(old, &a.Old); err != nil {
			break
		}
		if len(a.Old) > 2 {
			err = analytics.ErrInvalid
			break
		}
		a.Next = analytics.Contributions(summary, cutoff)
		for _, group := range [][]analytics.Contribution{a.Old, a.Next} {
			for _, c := range group {
				if !c.Bucket.Equal(c.Bucket.UTC().Truncate(time.Hour)) || c.Bin < -1 || c.Bin >= analytics.Bins {
					err = analytics.ErrInvalid
					break
				}
				if c.Counted && !c.Bucket.Before(cutoff) {
					wanted[hourKey{a.Queue, c.Bucket.UTC()}] = true
				}
			}
		}
		if err != nil {
			break
		}
		attempts = append(attempts, a)
	}
	readErr := rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	if readErr != nil {
		return 0, readErr
	}
	if len(attempts) == 0 {
		return 0, nil
	}
	keys := make([]hourKey, 0, len(wanted))
	for key := range wanted {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Queue != keys[j].Queue {
			return keys[i].Queue < keys[j].Queue
		}
		return keys[i].At.Before(keys[j].At)
	})
	keyJSON, err := json.Marshal(keys)
	if err != nil {
		return 0, err
	}
	current := map[hourKey]analytics.Bucket{}
	if len(keys) > 0 {
		data, readErr := tx.Query(ctx, `SELECT m.queue,m.bucket,m.enqueued,m.completed,m.failed,m.conflicting,m.missing_duration,m.histogram
			FROM metrics_hourly m JOIN jsonb_to_recordset($1::jsonb) AS k(queue text,bucket timestamptz)
			ON m.queue=k.queue AND m.bucket=k.bucket ORDER BY m.queue,m.bucket FOR UPDATE OF m`, keyJSON)
		if readErr != nil {
			return 0, readErr
		}
		for data.Next() {
			var b analytics.Bucket
			var histogram []int64
			if err = data.Scan(&b.Queue, &b.At, &b.Enqueued, &b.Completed, &b.Failed, &b.Conflicting, &b.MissingDuration, &histogram); err != nil {
				break
			}
			if len(histogram) != analytics.Bins {
				err = analytics.ErrInvalid
				break
			}
			copy(b.Histogram[:], histogram)
			b.At = b.At.UTC()
			if err = b.Summarize(); err != nil {
				break
			}
			current[hourKey{b.Queue, b.At}] = b
		}
		readErr = data.Err()
		data.Close()
		if err != nil {
			return 0, err
		}
		if readErr != nil {
			return 0, readErr
		}
	}
	// Existence is checked before deltas: expired aggregates cannot be subtracted
	// as though still present after a retention-policy increase.
	existed := map[hourKey]bool{}
	for k := range current {
		existed[k] = true
	}
	for _, a := range attempts {
		for _, step := range []struct {
			values []analytics.Contribution
			sign   int64
		}{{a.Old, -1}, {a.Next, 1}} {
			for _, c := range step.values {
				key := hourKey{a.Queue, c.Bucket.UTC()}
				if !c.Counted || c.Bucket.Before(cutoff) || (step.sign < 0 && !existed[key]) {
					continue
				}
				bucket := current[key]
				bucket.Queue, bucket.At = key.Queue, key.At
				if err = bucket.Add(c.Counts, step.sign); err != nil {
					return 0, err
				}
				if c.Bin >= 0 {
					if err = bucket.Histogram.Add(c.Bin, step.sign); err != nil {
						return 0, err
					}
				}
				current[key] = bucket
			}
		}
	}
	updates := make([]analytics.Bucket, 0, len(current))
	for _, key := range keys {
		if b, ok := current[key]; ok {
			if err = b.Summarize(); err != nil {
				return 0, err
			}
			updates = append(updates, b)
		}
	}
	if len(updates) > 0 {
		body, marshalErr := json.Marshal(updates)
		if marshalErr != nil {
			return 0, marshalErr
		}
		_, err = tx.Exec(ctx, `INSERT INTO metrics_hourly(queue,bucket,enqueued,completed,failed,conflicting,missing_duration,histogram,duration_count,p50_ms,p95_ms,p99_ms,updated_at)
			SELECT queue,bucket,enqueued,completed,failed,conflicting,missing_duration,histogram,duration_count,p50_ms,p95_ms,p99_ms,$2
			FROM jsonb_to_recordset($1::jsonb) AS b(queue text,bucket timestamptz,enqueued bigint,completed bigint,failed bigint,conflicting bigint,
			missing_duration bigint,histogram bigint[],duration_count bigint,p50_ms integer,p95_ms integer,p99_ms integer)
			ON CONFLICT(queue,bucket) DO UPDATE SET enqueued=EXCLUDED.enqueued,completed=EXCLUDED.completed,failed=EXCLUDED.failed,
			conflicting=EXCLUDED.conflicting,missing_duration=EXCLUDED.missing_duration,histogram=EXCLUDED.histogram,duration_count=EXCLUDED.duration_count,
			p50_ms=EXCLUDED.p50_ms,p95_ms=EXCLUDED.p95_ms,p99_ms=EXCLUDED.p99_ms,updated_at=EXCLUDED.updated_at`, body, now)
		if err != nil {
			return 0, err
		}
	}
	type cacheUpdate struct {
		attemptKey
		Contributions []analytics.Contribution `json:"contribution"`
	}
	cache := make([]cacheUpdate, 0, len(attempts))
	for _, a := range attempts {
		cache = append(cache, cacheUpdate{a.attemptKey, a.Next})
	}
	body, err := json.Marshal(cache)
	if err != nil {
		return 0, err
	}
	changed, err := tx.Exec(ctx, `UPDATE job_attempts a SET analytics_pending=false,analytics_contribution=c.contribution
		FROM jsonb_to_recordset($1::jsonb) AS c(queue text,job_id text,attempt smallint,contribution jsonb)
		WHERE a.queue=c.queue AND a.job_id=c.job_id AND a.attempt=c.attempt`, body)
	if err != nil {
		return 0, err
	}
	if changed.RowsAffected() != int64(len(attempts)) {
		return 0, errors.New("analytics cache checkpoint changed")
	}
	_, err = tx.Exec(ctx, "UPDATE analytics_state SET last_batch_at=$1 WHERE singleton", now)
	return len(attempts), err
}

func (s *Store) CleanupAnalytics(ctx context.Context, now time.Time) (int64, error) {
	ctx, cancel, tx, err := s.begin(ctx, 5*time.Second)
	if err != nil {
		return 0, err
	}
	defer cancel()
	defer rollback(tx)
	if err = advisory(ctx, tx, "folder", false); err != nil {
		return 0, err
	}
	cutoff := now.UTC().Add(-s.analyticsPolicy().Retention).Truncate(time.Hour)
	result, err := tx.Exec(ctx, `WITH expired AS(SELECT queue,bucket FROM metrics_hourly WHERE bucket<$1 ORDER BY bucket LIMIT 1000 FOR UPDATE)
		DELETE FROM metrics_hourly m USING expired e WHERE m.queue=e.queue AND m.bucket=e.bucket`, cutoff)
	if err != nil {
		return 0, err
	}
	if _, err = tx.Exec(ctx, `WITH expired AS(SELECT queue FROM analytics_queue_state WHERE last_stalled_prune_at<$1 LIMIT 1000 FOR UPDATE)
		DELETE FROM analytics_queue_state q USING expired e WHERE q.queue=e.queue`, cutoff); err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, `WITH expired AS(SELECT id FROM alerts_fired a WHERE resolved_at<$1
		AND NOT EXISTS(SELECT 1 FROM alert_notifications n WHERE n.alert_id=a.id AND n.status='pending') LIMIT 1000 FOR UPDATE)
		DELETE FROM alerts_fired a USING expired e WHERE a.id=e.id`, cutoff)
	if err != nil {
		return 0, err
	}
	if _, err = tx.Exec(ctx, "UPDATE analytics_state SET last_cleanup_at=$1 WHERE singleton", now.UTC()); err != nil {
		return 0, err
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

func (s *Store) RunAnalytics(ctx context.Context, logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	var lastCleanup time.Time
	for ctx.Err() == nil {
		n, err := s.RollupBatch(ctx, time.Now().UTC())
		if err != nil && ctx.Err() == nil {
			logger.Error("roll up attempts", "error", err)
		}
		if time.Since(lastCleanup) > time.Minute {
			if _, e := s.CleanupAnalytics(ctx, time.Now().UTC()); e != nil && ctx.Err() == nil {
				logger.Error("retain analytics", "error", e)
			}
			lastCleanup = time.Now()
		}
		if err == nil && n == analytics.BatchSize {
			continue
		}
		if !waitPoll(ctx, 250*time.Millisecond) {
			return
		}
	}
}
