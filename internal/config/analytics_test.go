package config

import (
	"strings"
	"testing"
	"time"
)

func TestAnalyticsConfigurationBoundsAliasesAndPrivateErrors(t *testing.T) {
	cfg, err := LoadFrom(baseEnv())
	if err != nil || cfg.Analytics.Retention != 400*24*time.Hour || cfg.AlertWebhookURL != "" {
		t.Fatal("invalid disabled-channel defaults", err)
	}
	cfg, err = LoadFrom(append(baseEnv(), "QUELENS_RETENTION_ROLLUP_DAYS=2", "QUEUELENS_RETENTION_ROLLUP_DAYS=3", "QUEUELENS_ALERT_WEBHOOK_URL=https://receiver.invalid/owned"))
	if err != nil || cfg.Analytics.Retention != 3*24*time.Hour {
		t.Fatal("canonical retention did not win", err)
	}
	for _, input := range []string{
		"QUEUELENS_RETENTION_ROLLUP_DAYS=0", "QUEUELENS_RETENTION_ROLLUP_DAYS=4001",
		"QUEUELENS_RETENTION_ROLLUP_DAYS=1.5", "QUEUELENS_ALERT_WEBHOOK_URL=http://private-receiver.invalid/secret-path",
		"QUEUELENS_ALERT_WEBHOOK_URL=https://secret-user:secret-password@receiver.invalid",
		"QUEUELENS_ALERT_WEBHOOK_TOKEN=secret-without-url",
	} {
		_, err = LoadFrom(append(baseEnv(), input))
		if err == nil {
			t.Fatal("invalid analytics configuration accepted")
		}
		if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "private-receiver") {
			t.Fatal("configuration value exposed")
		}
	}
}
