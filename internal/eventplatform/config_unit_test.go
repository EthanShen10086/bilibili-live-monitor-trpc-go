package eventplatform

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
)

func TestLoadConfigValidationAndDefaults(t *testing.T) {
	t.Setenv("EVENT_POSTGRES_DSN", "")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("expected error without DSN")
	}

	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	keysJSON, _ := json.Marshal(map[string]string{"k1": key})
	t.Setenv("EVENT_POSTGRES_DSN", "postgres://u:p@127.0.0.1:5432/db")
	t.Setenv("EVENT_CREDENTIAL_KEY_ID", "k1")
	t.Setenv("EVENT_CREDENTIAL_KEYS", string(keysJSON))
	t.Setenv("EVENT_ADMIN_SUBJECTS", " admin1 , admin2 , ")
	t.Setenv("EVENT_SMTP_ALLOWED_HOSTS", "smtp.example.com")
	t.Setenv("EVENT_KAFKA_BROKERS", "127.0.0.1:9092")
	t.Setenv("EVENT_OIDC_ISSUER", "https://issuer.example.com")
	t.Setenv("EVENT_RETENTION_DAYS", "30")
	t.Setenv("EVENT_TRACE_SAMPLE_RATIO", "0.5")
	t.Setenv("EVENT_REDIS_URL", "redis://127.0.0.1:6379/0")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("expected valid config, got %v", err)
	}
	if cfg.Kafka.Topic != "live.events.v1" || cfg.RetentionDays != 30 || len(cfg.AdminSubjects) != 2 {
		t.Fatalf("unexpected config: %+v", cfg)
	}

	// Bad Redis URL
	t.Setenv("EVENT_REDIS_URL", "http://bad")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("expected invalid redis url error")
	}
	t.Setenv("EVENT_REDIS_URL", "")

	// Bad retention days
	t.Setenv("EVENT_RETENTION_DAYS", "0")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("expected invalid retention error")
	}
	t.Setenv("EVENT_RETENTION_DAYS", "30")

	// Non-HTTPS issuer
	t.Setenv("EVENT_OIDC_ISSUER", "http://insecure.example.com")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("expected non-https issuer error")
	}
	t.Setenv("EVENT_OIDC_ISSUER", "https://issuer.example.com")

	// Bad sample ratio
	t.Setenv("EVENT_TRACE_SAMPLE_RATIO", "1.5")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("expected invalid trace sample ratio error")
	}
}

func TestImportGuardsAndRuntimeHelpers(t *testing.T) {
	if _, err := Import(context.Background(), Config{}, t.TempDir(), "", "", false); err == nil {
		t.Fatal("expected guard error when not stopped")
	}
	if _, err := Import(context.Background(), Config{}, t.TempDir(), "", "owner1", true); err == nil {
		t.Fatal("expected error when legacy config.yaml missing")
	}
	if typeName(nil) != "success" || typeName(domain.ErrConflict) != "conflict" || typeName(errors.New("x")) != "dependency_or_operation" {
		t.Fatal("typeName mismatch")
	}

	// tick executes and exits cleanly on cancel
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32
	err := tick(ctx, 5*time.Millisecond, func(context.Context) error {
		if calls.Add(1) >= 2 {
			cancel()
		}
		return errors.New("transient")
	})
	if err != nil || calls.Load() < 2 {
		t.Fatalf("tick failed: err=%v calls=%d", err, calls.Load())
	}

	// serveWorkerHealth starts and stops cleanly
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sCtx, sCancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveWorkerHealth(sCtx, ln, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
	}()
	resp, err := http.Get("http://" + ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	sCancel()
	if err := <-done; err != nil {
		t.Fatalf("serveWorkerHealth returned error: %v", err)
	}
}

func TestWorkerListenerAndRunUnreachable(t *testing.T) {
	// Missing file
	if _, err := workerListener(context.Background(), "/nonexistent/trpc_go.yaml"); err == nil {
		t.Fatal("expected error for missing config")
	}
	// Valid config with loopback port 0
	dir := t.TempDir()
	cfgPath := dir + "/trpc_go.yaml"
	body := "server:\n  service:\n    - name: trpc.live.platform.API\n      protocol: http\n      ip: 127.0.0.1\n      port: 0\n"
	if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := workerListener(context.Background(), cfgPath)
	if err != nil {
		t.Fatalf("workerListener valid: %v", err)
	}
	ln.Close()

	// Missing service name
	badBody := "server:\n  service:\n    - name: other.Service\n      protocol: http\n      ip: 127.0.0.1\n      port: 0\n"
	if err := os.WriteFile(cfgPath, []byte(badBody), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := workerListener(context.Background(), cfgPath); err == nil {
		t.Fatal("expected missing platform health service error")
	}

	// Run fails cleanly on unreachable postgres
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := Run(ctx, Config{DSN: "postgres://u:p@127.0.0.1:1/db?connect_timeout=1"}, "migrate", cfgPath); err == nil {
		t.Fatal("expected Run error on unreachable DSN")
	}
}
