package monitor

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/EthanShen10086/bilibili-common-go/natsutil"
	"github.com/EthanShen10086/bilibili-common-go/redact"
)

const (
	AppEnvProd    = "prod"
	AppEnvStaging = "staging"
	AppEnvDev     = "dev"
	AppEnvTest    = "test"

	defaultStagingMQStream = "BILI_STAGING_LIVE"
)

// NormalizeAppEnv normalizes raw APP_ENV values, defaulting empty values to "prod"
// for backwards compatibility with existing LaunchAgent plists.
func NormalizeAppEnv(raw string) (string, error) {
	env := strings.ToLower(strings.TrimSpace(raw))
	if env == "" {
		return AppEnvProd, nil
	}
	switch env {
	case AppEnvProd, AppEnvStaging, AppEnvDev, AppEnvTest:
		return env, nil
	default:
		return "", fmt.Errorf("无效的 APP_ENV %q（仅支持 prod|staging|dev|test）", raw)
	}
}

// ValidateEnvIsolation enforces hard environment isolation when APP_ENV is non-prod
// (dev, staging, or test):
//   - Refuses default production NATS endpoint (:4222) when MQ is enabled.
//   - Refuses production NATS stream name (BILI_LIVE) in non-prod.
//   - Refuses production Feishu webhooks; non-prod runs may only send to a webhook
//     explicitly bound via STAGING_FEISHU_WEBHOOK (and never identical to FEISHU_WEBHOOK).
//   - Refuses default production SQLite DB filenames when explicitly checked.
func ValidateEnvIsolation(env, natsURL, stream, webhookEnv, webhookValue, dbPath string) error {
	normalized, err := NormalizeAppEnv(env)
	if err != nil {
		return err
	}
	if normalized == AppEnvProd {
		return nil
	}
	if trimmedNATS := strings.TrimSpace(natsURL); trimmedNATS != "" && natsutil.IsDefaultLiveNATSURL(trimmedNATS) {
		return fmt.Errorf(
			"环境隔离拦截：APP_ENV=%s 禁止连接生产默认 NATS (%s)，请改用独立测试端口（例如 nats://127.0.0.1:14222）",
			normalized,
			redact.RedactURL(trimmedNATS),
		)
	}
	if trimmedStream := strings.TrimSpace(stream); strings.EqualFold(trimmedStream, defaultMQStream) {
		return fmt.Errorf(
			"环境隔离拦截：APP_ENV=%s 禁止使用生产 NATS 流 %q，请改用独立测试流前缀（例如 %s）",
			normalized,
			trimmedStream,
			defaultStagingMQStream,
		)
	}
	if strings.EqualFold(strings.TrimSpace(webhookEnv), "FEISHU_WEBHOOK") {
		return fmt.Errorf(
			"环境隔离拦截：APP_ENV=%s 禁止将 notification.group.webhook_env 指向生产 FEISHU_WEBHOOK，请改为 STAGING_FEISHU_WEBHOOK",
			normalized,
		)
	}
	if hook := strings.TrimSpace(webhookValue); hook != "" {
		prodHook := strings.TrimSpace(os.Getenv("FEISHU_WEBHOOK"))
		if prodHook != "" && hook == prodHook {
			return fmt.Errorf(
				"环境隔离拦截：APP_ENV=%s 禁止使用生产 FEISHU_WEBHOOK，请在独立测试群配置 STAGING_FEISHU_WEBHOOK",
				normalized,
			)
		}
		stagingHook := strings.TrimSpace(os.Getenv("STAGING_FEISHU_WEBHOOK"))
		if stagingHook == "" || hook != stagingHook {
			return fmt.Errorf(
				"环境隔离拦截：APP_ENV=%s 仅允许使用显式声明的 STAGING_FEISHU_WEBHOOK（禁止误推生产飞书群）",
				normalized,
			)
		}
	}
	if cleanDB := filepath.Clean(strings.TrimSpace(dbPath)); cleanDB != "" && cleanDB != "." {
		base := strings.ToLower(filepath.Base(cleanDB))
		if base == "state.db" || base == "monitor.sqlite" {
			return fmt.Errorf(
				"环境隔离拦截：APP_ENV=%s 禁止直接指向默认生产数据库文件名 %q，请使用独立的 staging/dev 数据库路径",
				normalized,
				base,
			)
		}
	}
	return nil
}

// ValidateConfigEnvIsolation validates a loaded Config against APP_ENV.
func ValidateConfigEnvIsolation(c Config, appEnv string) error {
	natsURL := ""
	stream := ""
	if c.MQ.Enabled {
		n := c.MQ.normalized()
		natsURL = n.NatsURL
		stream = n.Stream
	}
	webhookEnv := ""
	webhookValue := ""
	if c.Notification.Mode == "feishu_group" {
		webhookEnv = strings.TrimSpace(c.Notification.Group.Webhook)
		if webhookEnv != "" {
			webhookValue = os.Getenv(webhookEnv)
		}
	}
	return ValidateEnvIsolation(appEnv, natsURL, stream, webhookEnv, webhookValue, "")
}
