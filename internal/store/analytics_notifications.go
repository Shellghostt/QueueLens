package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shellghostt/queuelens/internal/analytics"
)

type NotificationLease struct {
	ID       int64
	Token    string
	Attempts int
	Event    analytics.Notification
}

func (s *Store) ClaimNotification(ctx context.Context, now time.Time) (NotificationLease, error) {
	var lease NotificationLease
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return lease, err
	}
	lease.Token = hex.EncodeToString(random[:])
	ctx, cancel, tx, err := s.begin(ctx, 5*time.Second)
	if err != nil {
		return lease, err
	}
	defer cancel()
	defer rollback(tx)
	if _, err = tx.Exec(ctx, `WITH expired AS(SELECT id FROM alert_notifications WHERE status='pending' AND attempts>=5
		AND (lease_until IS NULL OR lease_until<=$1) LIMIT 100 FOR UPDATE SKIP LOCKED)
		UPDATE alert_notifications n SET status='failed',lease_token=NULL,lease_until=NULL FROM expired e WHERE n.id=e.id`, now.UTC()); err != nil {
		return lease, err
	}
	var payload []byte
	err = tx.QueryRow(ctx, `WITH due AS(SELECT n.id FROM alert_notifications n WHERE n.status='pending' AND n.attempts<5
		AND n.next_attempt<=$1 AND (n.lease_until IS NULL OR n.lease_until<=$1)
		AND NOT EXISTS(SELECT 1 FROM alert_notifications old WHERE old.alert_id=n.alert_id AND old.id<n.id AND old.status='pending')
		ORDER BY n.id LIMIT 1 FOR UPDATE OF n SKIP LOCKED)
		UPDATE alert_notifications n SET lease_token=$2,lease_until=$3,attempts=attempts+1 FROM due WHERE n.id=due.id
		RETURNING n.id,n.attempts,n.payload`, now.UTC(), lease.Token, now.UTC().Add(30*time.Second)).Scan(&lease.ID, &lease.Attempts, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		if e := tx.Commit(ctx); e != nil {
			return NotificationLease{}, e
		}
		return NotificationLease{}, nil
	}
	if err != nil {
		return NotificationLease{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return NotificationLease{}, err
	}
	if len(payload) > 16384 {
		return lease, analytics.ErrInvalid
	}
	if err = json.Unmarshal(payload, &lease.Event); err != nil {
		return lease, analytics.ErrInvalid
	}
	lease.Event.ID = lease.ID
	return lease, nil
}

// Token and deadline fence a late sender; delivery acknowledgement is never
// treated as proof that a receiver applied an event exactly once.
func (s *Store) FinishNotification(ctx context.Context, lease NotificationLease, now time.Time, delivered bool) (bool, error) {
	if lease.ID < 1 || lease.Token == "" || lease.Attempts < 1 || lease.Attempts > 5 {
		return false, analytics.ErrInvalid
	}
	status := "pending"
	if delivered {
		status = "delivered"
	} else if lease.Attempts >= 5 {
		status = "failed"
	}
	delays := []time.Duration{time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result, err := s.pool.Exec(ctx, `UPDATE alert_notifications SET status=$4,next_attempt=$5,lease_token=NULL,lease_until=NULL
		WHERE id=$1 AND lease_token=$2 AND lease_until>$3 AND status='pending' AND attempts=$6`, lease.ID, lease.Token, now.UTC(), status, now.UTC().Add(delays[lease.Attempts-1]), lease.Attempts)
	if err != nil {
		return false, err
	}
	return result.RowsAffected() == 1, nil
}

func (s *Store) DisableNotifications(ctx context.Context, now time.Time) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result, err := s.pool.Exec(ctx, `WITH due AS(SELECT id FROM alert_notifications WHERE status='pending'
		AND (lease_until IS NULL OR lease_until<=$1) LIMIT 100 FOR UPDATE SKIP LOCKED)
		UPDATE alert_notifications n SET status='disabled',lease_token=NULL,lease_until=NULL FROM due WHERE n.id=due.id`, now.UTC())
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

func (s *Store) NotifyOnce(ctx context.Context, sender analytics.Sender, now time.Time) (bool, error) {
	started := time.Now()
	if sender == nil {
		n, err := s.DisableNotifications(ctx, now)
		return n > 0, err
	}
	lease, err := s.ClaimNotification(ctx, now)
	if lease.ID == 0 {
		return false, err
	}
	delivered := false
	var sendErr error
	if err == nil {
		sendErr = sender.Send(ctx, lease.Event)
		delivered = sendErr == nil
	}
	acknowledged, finishErr := s.FinishNotification(ctx, lease, now.UTC().Add(time.Since(started)), delivered)
	if finishErr != nil {
		return true, finishErr
	}
	if !acknowledged {
		return true, analytics.ErrUnavailable
	}
	if sendErr != nil {
		return true, analytics.ErrDelivery
	}
	return true, err
}

func (s *Store) RunNotifications(ctx context.Context, sender analytics.Sender, logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	for ctx.Err() == nil {
		for range 32 {
			more, err := s.NotifyOnce(ctx, sender, time.Now().UTC())
			if err != nil && ctx.Err() == nil {
				logger.Error("alert notification operation failed")
			}
			if err != nil || !more || ctx.Err() != nil {
				break
			}
		}
		if !waitPoll(ctx, analytics.Tick) {
			return
		}
	}
}
