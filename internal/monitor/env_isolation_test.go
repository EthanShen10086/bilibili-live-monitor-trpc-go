package monitor

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNormalizeAppEnv(t *testing.T) {
	cases := []struct {
		raw     string
		want    string
		wantErr bool
	}{
		{"", AppEnvProd, false},
		{"  ", AppEnvProd, false},
		{"PROD", AppEnvProd, false},
		{"staging", AppEnvStaging, false},
		{"Dev", AppEnvDev, false},
		{"test", AppEnvTest, false},
		{"canary", "", true},
	}
	for _, tc := range cases {
		got, err := NormalizeAppEnv(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("NormalizeAppEnv(%q) expected error, got %q", tc.raw, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("NormalizeAppEnv(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
	}
}

func TestValidateEnvIsolation(t *testing.T) {
	t.Setenv("FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/prod")
	t.Setenv("STAGING_FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/stg")

	// prod allows everything
	if err := ValidateEnvIsolation("prod", "nats://127.0.0.1:4222", "BILI_LIVE", "FEISHU_WEBHOOK", os.Getenv("FEISHU_WEBHOOK"), "var/state.db"); err != nil {
		t.Fatalf("prod should be allowed, got: %v", err)
	}
	// invalid APP_ENV rejected
	if err := ValidateEnvIsolation("bogus", "", "", "", "", ""); err == nil {
		t.Fatal("expected error for invalid APP_ENV")
	}
	// staging rejects default :4222 NATS
	if err := ValidateEnvIsolation("staging", "nats://127.0.0.1:4222", "BILI_STAGING_LIVE", "STAGING_FEISHU_WEBHOOK", os.Getenv("STAGING_FEISHU_WEBHOOK"), "var/staging.db"); err == nil || !strings.Contains(err.Error(), "NATS") {
		t.Fatalf("expected NATS isolation error, got: %v", err)
	}
	// staging rejects prod stream BILI_LIVE
	if err := ValidateEnvIsolation("staging", "nats://127.0.0.1:14222", "BILI_LIVE", "STAGING_FEISHU_WEBHOOK", os.Getenv("STAGING_FEISHU_WEBHOOK"), "var/staging.db"); err == nil || !strings.Contains(err.Error(), "BILI_LIVE") {
		t.Fatalf("expected stream isolation error, got: %v", err)
	}
	// staging rejects FEISHU_WEBHOOK env name
	if err := ValidateEnvIsolation("staging", "nats://127.0.0.1:14222", "BILI_STAGING_LIVE", "FEISHU_WEBHOOK", "", "var/staging.db"); err == nil || !strings.Contains(err.Error(), "FEISHU_WEBHOOK") {
		t.Fatalf("expected webhook_env isolation error, got: %v", err)
	}
	// staging rejects prod webhook value
	if err := ValidateEnvIsolation("dev", "nats://127.0.0.1:14222", "BILI_STAGING_LIVE", "STAGING_FEISHU_WEBHOOK", os.Getenv("FEISHU_WEBHOOK"), "var/staging.db"); err == nil || !strings.Contains(err.Error(), "FEISHU_WEBHOOK") {
		t.Fatalf("expected prod webhook value error, got: %v", err)
	}
	// staging rejects arbitrary webhook not matching STAGING_FEISHU_WEBHOOK
	if err := ValidateEnvIsolation("staging", "nats://127.0.0.1:14222", "BILI_STAGING_LIVE", "STAGING_FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/other", "var/staging.db"); err == nil || !strings.Contains(err.Error(), "STAGING_FEISHU_WEBHOOK") {
		t.Fatalf("expected staging webhook mismatch error, got: %v", err)
	}
	// staging rejects prod DB filename
	if err := ValidateEnvIsolation("staging", "nats://127.0.0.1:14222", "BILI_STAGING_LIVE", "STAGING_FEISHU_WEBHOOK", os.Getenv("STAGING_FEISHU_WEBHOOK"), "var/state.db"); err == nil || !strings.Contains(err.Error(), "state.db") {
		t.Fatalf("expected db isolation error, got: %v", err)
	}
	// valid staging passes
	if err := ValidateEnvIsolation("staging", "nats://127.0.0.1:14222", "BILI_STAGING_LIVE", "STAGING_FEISHU_WEBHOOK", os.Getenv("STAGING_FEISHU_WEBHOOK"), "var/staging-state.db"); err != nil {
		t.Fatalf("valid staging config should pass, got: %v", err)
	}
}

func TestConfigLoadSupportsStagingExampleAndConfigFileEnv(t *testing.T) {
	t.Setenv("APP_ENV", "staging")
	t.Setenv("STAGING_FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/stg2")
	t.Setenv("STAGING_FEISHU_WEBHOOK_SECRET", "staging-secret")
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONFIG_FILE", "config.staging.example.yaml")
	cfg, err := Load(root)
	if err != nil {
		t.Fatalf("loading config.staging.example.yaml under APP_ENV=staging failed: %v", err)
	}
	if cfg.MQ.Stream != "BILI_STAGING_LIVE" {
		t.Fatalf("expected BILI_STAGING_LIVE, got %q", cfg.MQ.Stream)
	}

	// Prod config.yaml must be blocked when APP_ENV=staging
	t.Setenv("CONFIG_FILE", "config.yaml")
	if _, err := Load(root); err == nil {
		t.Fatal("expected prod config.yaml to be rejected under APP_ENV=staging")
	}
}
