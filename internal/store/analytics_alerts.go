package store

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shellghostt/queuelens/internal/analytics"
)

const ruleColumns = "id::text,name,kind,queue,worker_id,threshold,window_s,enabled,version,updated_at"

func scanRule(row pgx.Row) (analytics.Rule, error) {
	var r analytics.Rule
	err := row.Scan(&r.ID, &r.Name, &r.Kind, &r.Queue, &r.WorkerID, &r.Threshold, &r.WindowSeconds, &r.Enabled, &r.Version, &r.UpdatedAt)
	return r, err
}

func (r *AnalyticsReader) Rules(ctx context.Context) ([]analytics.Rule, error) {
	ctx, cancel := context.WithTimeout(ctx, analytics.QueryTimeout)
	defer cancel()
	rows, err := r.store.pool.Query(ctx, "SELECT "+ruleColumns+" FROM alert_rules ORDER BY id LIMIT 101")
	if err != nil {
		return nil, analytics.ErrUnavailable
	}
	defer rows.Close()
	result := make([]analytics.Rule, 0)
	for rows.Next() {
		rule, e := scanRule(rows)
		if e != nil {
			return nil, analytics.ErrUnavailable
		}
		if rule.Validate() != nil {
			return nil, analytics.ErrUnavailable
		}
		result = append(result, rule)
	}
	if rows.Err() != nil || len(result) > 100 {
		return nil, analytics.ErrUnavailable
	}
	return result, nil
}

func (r *AnalyticsReader) SaveRule(ctx context.Context, rule analytics.Rule, create bool, now time.Time) (analytics.Rule, error) {
	if rule.Validate() != nil || (!create && (!analytics.ValidRuleID(rule.ID) || rule.Version < 1 || rule.Version >= analytics.MaxSafe)) {
		return analytics.Rule{}, analytics.ErrInvalid
	}
	ctx, cancel, tx, err := r.store.begin(ctx, 5*time.Second)
	if err != nil {
		return analytics.Rule{}, err
	}
	defer cancel()
	defer rollback(tx)
	if err = advisory(ctx, tx, "alerts", false); err != nil {
		return analytics.Rule{}, err
	}
	args := []any{rule.Name, rule.Kind, rule.Queue, rule.WorkerID, rule.Threshold, rule.WindowSeconds, rule.Enabled, now.UTC()}
	var saved analytics.Rule
	if create {
		var count int
		if err = tx.QueryRow(ctx, "SELECT count(*) FROM alert_rules").Scan(&count); err != nil {
			return saved, err
		}
		if count >= 100 {
			return saved, analytics.ErrInvalid
		}
		saved, err = scanRule(tx.QueryRow(ctx, `INSERT INTO alert_rules(name,kind,queue,worker_id,threshold,window_s,enabled,updated_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING `+ruleColumns, args...))
	} else {
		args = append(args, rule.ID, rule.Version)
		saved, err = scanRule(tx.QueryRow(ctx, `UPDATE alert_rules SET name=$1,kind=$2,queue=$3,worker_id=$4,threshold=$5,
			window_s=$6,enabled=$7,updated_at=$8,version=version+1 WHERE id=$9 AND version=$10 RETURNING `+ruleColumns, args...))
		if errors.Is(err, pgx.ErrNoRows) {
			var exists bool
			if e := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM alert_rules WHERE id=$1)", rule.ID).Scan(&exists); e != nil {
				return saved, e
			}
			if exists {
				return saved, analytics.ErrConflict
			}
			return saved, analytics.ErrNotFound
		}
	}
	if err != nil {
		return saved, err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO alert_state(rule_id) VALUES($1) ON CONFLICT DO NOTHING", saved.ID); err != nil {
		return saved, err
	}
	if !create {
		var active *int64
		if err = tx.QueryRow(ctx, "SELECT active_id FROM alert_state WHERE rule_id=$1 FOR UPDATE", saved.ID).Scan(&active); err != nil {
			return saved, err
		}
		if active != nil {
			if err = resolveAlertTx(ctx, tx, *active, now.UTC(), "rule_changed", nil); err != nil {
				return saved, err
			}
		}
		if _, err = tx.Exec(ctx, "UPDATE alert_state SET active_id=NULL,pending_since=NULL,last_tick=NULL WHERE rule_id=$1", saved.ID); err != nil {
			return saved, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return saved, err
	}
	return saved, nil
}

func alertFromRow(row pgx.Row, delivery bool) (analytics.Alert, error) {
	var a analytics.Alert
	var payload []byte
	dest := []any{&a.ID, &a.RuleID, &a.WindowStart, &a.FiredAt, &a.ResolvedAt, &a.Value, &payload}
	if delivery {
		dest = append(dest, &a.Delivery)
	}
	err := row.Scan(dest...)
	if err != nil {
		return a, err
	}
	if len(payload) > 8192 {
		return a, analytics.ErrInvalid
	}
	if err = json.Unmarshal(payload, &a.Rule); err != nil {
		return a, err
	}
	return a, nil
}

const alertColumns = "id,rule_id::text,window_start,fired_at,resolved_at,value,rule_payload"

func queueAlertNotification(ctx context.Context, tx pgx.Tx, a analytics.Alert, transition, reason string, at time.Time, value *float64) error {
	event := analytics.Notification{AlertID: a.ID, Transition: transition, At: at, Alert: a, Reason: reason, ObservedValue: value}
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO alert_notifications(alert_id,transition,at,payload,next_attempt)
		VALUES($1,$2,$3,$4,$3) ON CONFLICT(alert_id,transition) DO NOTHING`, a.ID, transition, at, body)
	return err
}

func resolveAlertTx(ctx context.Context, tx pgx.Tx, id int64, now time.Time, reason string, value *float64) error {
	a, err := alertFromRow(tx.QueryRow(ctx, "UPDATE alerts_fired SET resolved_at=$2 WHERE id=$1 AND resolved_at IS NULL RETURNING "+alertColumns, id, now), false)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return queueAlertNotification(ctx, tx, a, "resolved", reason, now, value)
}

func alignedWindow(now time.Time, seconds int) time.Time {
	n := now.UTC().Unix()
	width := int64(seconds)
	base := n / width
	if n < 0 && n%width != 0 {
		base--
	}
	return time.Unix(base*width, 0).UTC()
}

func (r *AnalyticsReader) evaluateRule(ctx context.Context, rule analytics.Rule, sample analytics.Sample, now time.Time) (int, error) {
	ctx, cancel, tx, err := r.store.begin(ctx, 5*time.Second)
	if err != nil {
		return 0, err
	}
	defer cancel()
	defer rollback(tx)
	if err = advisory(ctx, tx, "alerts", false); err != nil {
		return 0, err
	}
	current, err := scanRule(tx.QueryRow(ctx, "SELECT "+ruleColumns+" FROM alert_rules WHERE id=$1 FOR UPDATE", rule.ID))
	if err != nil {
		return 0, err
	}
	if current.Version != rule.Version {
		return 0, nil
	}
	var old analytics.AlertState
	if err = tx.QueryRow(ctx, "SELECT last_tick,pending_since,active_id FROM alert_state WHERE rule_id=$1 FOR UPDATE", rule.ID).Scan(&old.LastTick, &old.PendingSince, &old.ActiveID); err != nil {
		return 0, err
	}
	decision := analytics.Evaluate(rule, old, sample, now)
	if old.LastTick != nil && decision.State.LastTick != nil && old.LastTick.Equal(*decision.State.LastTick) {
		return 0, nil
	}
	changes := 0
	if decision.Resolve && old.ActiveID != nil {
		if err = resolveAlertTx(ctx, tx, *old.ActiveID, now.UTC(), "condition_cleared", &sample.Value); err != nil {
			return 0, err
		}
		changes++
	}
	if decision.Fire {
		body, e := json.Marshal(rule)
		if e != nil {
			return 0, e
		}
		window := alignedWindow(now, rule.WindowSeconds)
		a, e := alertFromRow(tx.QueryRow(ctx, `INSERT INTO alerts_fired(rule_id,queue,window_start,fired_at,value,rule_payload)
			VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(rule_id,window_start) DO NOTHING RETURNING `+alertColumns, rule.ID, rule.Queue, window, now.UTC(), sample.Value, body), false)
		if e != nil && !errors.Is(e, pgx.ErrNoRows) {
			return 0, e
		}
		if e == nil {
			decision.State.ActiveID = &a.ID
			decision.State.PendingSince = nil
			if e = queueAlertNotification(ctx, tx, a, "fired", "threshold_crossed", now.UTC(), &sample.Value); e != nil {
				return 0, e
			}
			changes++
		}
	}
	_, err = tx.Exec(ctx, "UPDATE alert_state SET last_tick=$2,pending_since=$3,active_id=$4 WHERE rule_id=$1", rule.ID, decision.State.LastTick, decision.State.PendingSince, decision.State.ActiveID)
	if err != nil {
		return 0, err
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	return changes, nil
}

func (r *AnalyticsReader) EvaluateAlerts(ctx context.Context, now time.Time) (int, error) {
	rules, err := r.Rules(ctx)
	if err != nil {
		return 0, err
	}
	changes := 0
	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		sample := r.sample(ctx, rule, now.UTC())
		n, e := r.evaluateRule(ctx, rule, sample, now)
		if e != nil {
			return changes, e
		}
		changes += n
	}
	return changes, nil
}

func (r *AnalyticsReader) RunAlerts(ctx context.Context, logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	for ctx.Err() == nil {
		if _, err := r.EvaluateAlerts(ctx, time.Now().UTC()); err != nil && ctx.Err() == nil {
			logger.Error("evaluate alert rules", "error", err)
		}
		if !waitPoll(ctx, analytics.Tick) {
			return
		}
	}
}

func (r *AnalyticsReader) History(ctx context.Context, q analytics.HistoryQuery) (analytics.HistoryPage, error) {
	result := analytics.HistoryPage{Items: []analytics.Alert{}, Consistency: "live_id_keyset"}
	var err error
	q, err = q.Normalize()
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(ctx, analytics.QueryTimeout)
	defer cancel()
	rows, err := r.store.pool.Query(ctx, `SELECT `+alertColumns+`,COALESCE((SELECT status FROM alert_notifications n WHERE n.alert_id=alerts_fired.id ORDER BY n.id DESC LIMIT 1),'')
		FROM alerts_fired WHERE ($1='' OR queue=$1) AND ($2::bigint=0 OR id<$2)
		AND ($3='all' OR ($3='active' AND resolved_at IS NULL) OR ($3='resolved' AND resolved_at IS NOT NULL)) ORDER BY id DESC LIMIT $4`, q.Queue, q.Before, q.Status, q.Limit+1)
	if err != nil {
		return result, analytics.ErrUnavailable
	}
	defer rows.Close()
	for rows.Next() {
		a, e := alertFromRow(rows, true)
		if e != nil {
			return result, analytics.ErrUnavailable
		}
		result.Items = append(result.Items, a)
	}
	if rows.Err() != nil {
		return result, analytics.ErrUnavailable
	}
	if len(result.Items) > q.Limit {
		result.Items = result.Items[:q.Limit]
		id := result.Items[len(result.Items)-1].ID
		result.NextBefore = &id
	}
	return result, nil
}
