package config

import (
	"strconv"
	"time"

	"github.com/shellghostt/queuelens/internal/analytics"
)

func loadAnalytics(env map[string]string, cfg *Config) error {
	cfg.Analytics = analytics.DefaultPolicy()
	if value, ok := lookup(env, "QUEUELENS_RETENTION_ROLLUP_DAYS", "QUELENS_RETENTION_ROLLUP_DAYS"); ok {
		days, err := strconv.Atoi(value)
		if err != nil || days < 1 || days > 4000 {
			return &Error{Problem: "QUEUELENS_RETENTION_ROLLUP_DAYS must be 1..4000"}
		}
		cfg.Analytics.Retention = time.Duration(days) * 24 * time.Hour
	}
	cfg.AlertWebhookURL, _ = lookup(env, "QUEUELENS_ALERT_WEBHOOK_URL", "QUELENS_ALERT_WEBHOOK_URL")
	cfg.AlertWebhookToken, _ = lookup(env, "QUEUELENS_ALERT_WEBHOOK_TOKEN", "QUELENS_ALERT_WEBHOOK_TOKEN")
	webhook, err := analytics.NewWebhook(cfg.AlertWebhookURL, cfg.AlertWebhookToken, nil)
	if err != nil {
		return &Error{Problem: "invalid alert webhook configuration; HTTPS and a bounded credential required"}
	}
	if webhook != nil {
		webhook.Close()
	}
	return nil
}
