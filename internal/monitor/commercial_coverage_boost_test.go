package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"trpc.group/trpc-go/trpc-go/client"

	transcript "github.com/EthanShen10086/bilibili-live-monitor-trpc-go/api/transcript/v1"
)

type stubTranscriptProxy struct {
	transcript.TranscriptServiceClientProxy
	startRsp *transcript.JobResponse
	startErr error
	stopRsp  *transcript.JobResponse
	stopErr  error
}

func (s *stubTranscriptProxy) StartLiveJob(_ context.Context, _ *transcript.StartLiveJobRequest, _ ...client.Option) (*transcript.JobResponse, error) {
	return s.startRsp, s.startErr
}

func (s *stubTranscriptProxy) StopLiveJob(_ context.Context, _ *transcript.StopLiveJobRequest, _ ...client.Option) (*transcript.JobResponse, error) {
	return s.stopRsp, s.stopErr
}

func TestTrpcTranscriptClientBranches(t *testing.T) {
	ctx := WithTraceID(context.Background(), "0123456789abcdef0123456789abcdef")
	obs := Observation{RoomID: 1616, DisplayName: "tester", Title: "live", Start: "2027-01-01T00:00:00Z"}

	// StartLiveJob: ok, rpc error, nil response, ok=false with error msg, ok=false empty msg
	for _, tc := range []struct {
		name    string
		proxy   *stubTranscriptProxy
		wantErr bool
	}{
		{"start_ok", &stubTranscriptProxy{startRsp: &transcript.JobResponse{Ok: true}}, false},
		{"start_rpc_err", &stubTranscriptProxy{startErr: errors.New("rpc down")}, true},
		{"start_nil_rsp", &stubTranscriptProxy{}, true},
		{"start_rejected_msg", &stubTranscriptProxy{startRsp: &transcript.JobResponse{Ok: false, Error: "busy"}}, true},
		{"start_rejected_empty", &stubTranscriptProxy{startRsp: &transcript.JobResponse{Ok: false}}, true},
	} {
		c := &trpcTranscriptClient{proxy: tc.proxy, timeout: time.Second, token: "tok"}
		err := c.StartLiveJob(ctx, obs)
		if (err != nil) != tc.wantErr {
			t.Fatalf("%s: err=%v wantErr=%v", tc.name, err, tc.wantErr)
		}
	}

	// StopLiveJob: ok, rpc error, nil response, ok=false with error msg, ok=false empty msg
	for _, tc := range []struct {
		name    string
		proxy   *stubTranscriptProxy
		wantErr bool
	}{
		{"stop_ok", &stubTranscriptProxy{stopRsp: &transcript.JobResponse{Ok: true}}, false},
		{"stop_rpc_err", &stubTranscriptProxy{stopErr: errors.New("rpc down")}, true},
		{"stop_nil_rsp", &stubTranscriptProxy{}, true},
		{"stop_rejected_msg", &stubTranscriptProxy{stopRsp: &transcript.JobResponse{Ok: false, Error: "not found"}}, true},
		{"stop_rejected_empty", &stubTranscriptProxy{stopRsp: &transcript.JobResponse{Ok: false}}, true},
	} {
		c := &trpcTranscriptClient{proxy: tc.proxy, timeout: time.Second, token: "tok"}
		err := c.StopLiveJob(ctx, 1616)
		if (err != nil) != tc.wantErr {
			t.Fatalf("%s: err=%v wantErr=%v", tc.name, err, tc.wantErr)
		}
	}
}

func TestBoundedLogsDefaultsTrimPruneAndRotate(t *testing.T) {
	dir := t.TempDir()
	// Default getters
	var zero LogRotator
	if zero.maxSize() != LogLimit || zero.maxBackups() != LogMaxBackups || zero.maxAge() != LogMaxAge {
		t.Fatal("unexpected zero LogRotator defaults")
	}
	if zero.now().IsZero() {
		t.Fatal("zero.now() returned zero time")
	}

	// trimLogTo: missing file, small file, oversized file
	logFile := filepath.Join(dir, "app.log")
	if err := trimLogTo(logFile, 16); err != nil {
		t.Fatalf("trimLogTo missing file failed: %v", err)
	}
	if err := os.WriteFile(logFile, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := trimLogTo(logFile, 16); err != nil {
		t.Fatalf("trimLogTo small file failed: %v", err)
	}
	if err := os.WriteFile(logFile, []byte("0123456789abcdefghijklmnopqrstuvwxyz"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := trimLogTo(logFile, 10); err != nil {
		t.Fatalf("trimLogTo large file failed: %v", err)
	}
	got, _ := os.ReadFile(logFile)
	if len(got) != 10 {
		t.Fatalf("expected trimmed len 10, got %d", len(got))
	}

	// pruneExpired & rotate with custom Now
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	r := LogRotator{MaxSize: 32, MaxBackups: 2, MaxAge: 24 * time.Hour, Now: func() time.Time { return now }}
	b1 := logFile + ".1"
	b2 := logFile + ".2"
	if err := os.WriteFile(b1, []byte("old1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b2, []byte("old2"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := now.Add(-48 * time.Hour)
	_ = os.Chtimes(b2, oldTime, oldTime)
	if err := r.pruneExpired(logFile); err != nil {
		t.Fatalf("pruneExpired failed: %v", err)
	}
	if _, err := os.Stat(b2); !os.IsNotExist(err) {
		t.Fatal("expected expired backup .2 to be pruned")
	}
	if err := r.rotate(logFile); err != nil {
		t.Fatalf("rotate failed: %v", err)
	}
}

func TestConfigLoadEnvAndValidateErrors(t *testing.T) {
	dir := t.TempDir()
	// Missing config.yaml
	if _, err := Load(dir); err == nil {
		t.Fatal("expected error for missing config.yaml")
	}
	// Invalid YAML
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("bad: [yaml"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir); err == nil {
		t.Fatal("expected invalid YAML error")
	}
	// Multi-document YAML
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("subscription:\n  room_id: 1\n---\nsubscription:\n  room_id: 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir); err == nil {
		t.Fatal("expected multi-document YAML error")
	}

	// LoadEnv: bad permissions
	envDir := t.TempDir()
	envPath := filepath.Join(envDir, ".env")
	if err := os.WriteFile(envPath, []byte("FOO=bar\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := LoadEnv(envDir); err == nil {
		t.Fatal("expected error for 0644 .env")
	}
	// LoadEnv: invalid assignment
	if err := os.WriteFile(envPath, []byte("NOT_AN_ASSIGNMENT\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(envPath, 0o600)
	if err := LoadEnv(envDir); err == nil {
		t.Fatal("expected error for invalid .env line")
	}
	// LoadEnv: valid export + comment + quoted value
	if err := os.WriteFile(envPath, []byte("# comment\n\nexport TEST_LIVE_LOAD_ENV_KEY=\"val123\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Unsetenv("TEST_LIVE_LOAD_ENV_KEY")
	t.Cleanup(func() { _ = os.Unsetenv("TEST_LIVE_LOAD_ENV_KEY") })
	if err := LoadEnv(envDir); err != nil {
		t.Fatalf("valid LoadEnv failed: %v", err)
	}
	if os.Getenv("TEST_LIVE_LOAD_ENV_KEY") != "val123" {
		t.Fatalf("unexpected env value: %q", os.Getenv("TEST_LIVE_LOAD_ENV_KEY"))
	}

	// minutes() edge cases
	if m, err := minutes("24:00"); err != nil || m != 1440 {
		t.Fatalf("minutes(24:00) = (%d, %v)", m, err)
	}
	for _, bad := range []string{"9:00", "25:00", "12:60", "aa:00", "12:bb"} {
		if _, err := minutes(bad); err == nil {
			t.Fatalf("expected error for minutes(%q)", bad)
		}
	}

	// Config.Validate error branches
	base := testConfig(t)
	badRatio := -0.1
	c := base
	c.Observability.SampleRatio = &badRatio
	if err := c.Validate(); err == nil {
		t.Fatal("expected sample_ratio error")
	}
	badDays := 5000
	c = base
	c.Maintenance.RetentionDays = &badDays
	if err := c.Validate(); err == nil {
		t.Fatal("expected retention_days error")
	}
	c = base
	c.Deployment.Active = "invalid"
	if err := c.Validate(); err == nil {
		t.Fatal("expected deployment.active error")
	}
	badNotified := 99
	c = base
	c.Detector.Polling.NotifiedLiveMinutes = &badNotified
	if err := c.Validate(); err == nil {
		t.Fatal("expected notified_live_interval_minutes error")
	}
	c = base
	c.Detector.Mode = "bogus"
	if err := c.Validate(); err == nil {
		t.Fatal("expected detector mode error")
	}
	one := 1
	sixty := 60
	c = base
	c.Detector.Polling.IntervalMinutes = &one
	c.Detector.Polling.Interval = &sixty
	if err := c.Validate(); err == nil {
		t.Fatal("expected interval conflict error")
	}
	badMin := 99
	c = base
	c.Detector.Polling.IntervalMinutes = &badMin
	c.Detector.Polling.Interval = nil
	if err := c.Validate(); err == nil {
		t.Fatal("expected interval_minutes range error")
	}
	c = base
	c.Notification.Format = "xml"
	if err := c.Validate(); err == nil {
		t.Fatal("expected notification.format error")
	}
	c = base
	c.Notification.Mode = "sms"
	if err := c.Validate(); err == nil {
		t.Fatal("expected notification.mode error")
	}
	c = base
	c.Notification.TTL = 0
	if err := c.Validate(); err == nil {
		t.Fatal("expected notification.ttl error")
	}
	c = base
	c.Notification.Mode = "feishu_private"
	c.Notification.Private.IDType = "invalid_id_type"
	if err := c.Validate(); err == nil {
		t.Fatal("expected receive_id_type error")
	}
	c = base
	c.Schedule.Timezone = "Mars/Olympus"
	if err := c.Validate(); err == nil {
		t.Fatal("expected timezone error")
	}
}

func TestOfficialStartErrorBranches(t *testing.T) {
	c := testConfig(t)
	c.Detector.Mode = "official"
	c.Detector.Official.AppID = "TEST_OFF_APP_ID"
	c.Detector.Official.KeyID = "TEST_OFF_KEY_ID"
	c.Detector.Official.KeySecret = "TEST_OFF_KEY_SECRET"
	c.Detector.Official.Anchor = "TEST_OFF_ANCHOR"
	t.Setenv("TEST_OFF_KEY_ID", "kid")
	t.Setenv("TEST_OFF_KEY_SECRET", "ksec")
	t.Setenv("TEST_OFF_ANCHOR", "anchor")

	// 1. Invalid app_id
	t.Setenv("TEST_OFF_APP_ID", "not-a-number")
	o := NewOfficial(c, NewHTTP(), c.Subscription.RoomID)
	if err := o.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "invalid_app_id") {
		t.Fatalf("expected invalid_app_id, got %v", err)
	}

	// Helper to run against fake Official API via custom Transport
	runWithResp := func(body any) error {
		t.Setenv("TEST_OFF_APP_ID", "12345")
		raw, _ := json.Marshal(map[string]any{"code": 0, "data": body})
		h := NewHTTP()
		h.Client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Type", "application/json")
			_, _ = rec.Write(raw)
			return rec.Result(), nil
		})
		off := NewOfficial(c, h, c.Subscription.RoomID)
		return off.Start(context.Background())
	}

	// 2. Room mismatch
	err := runWithResp(map[string]any{
		"game_info":      map[string]any{"game_id": "g1"},
		"anchor_info":    map[string]any{"room_id": 999999},
		"websocket_info": map[string]any{"auth_body": "auth", "wss_link": []string{"wss://127.0.0.1:1/sub"}},
	})
	if err == nil || !strings.Contains(err.Error(), "authorized_room_mismatch") {
		t.Fatalf("expected authorized_room_mismatch, got %v", err)
	}

	// 3. Missing schema fields
	err = runWithResp(map[string]any{
		"game_info":      map[string]any{"game_id": ""},
		"anchor_info":    map[string]any{"room_id": c.Subscription.RoomID},
		"websocket_info": map[string]any{"auth_body": "", "wss_link": []string{}},
	})
	if err == nil || !strings.Contains(err.Error(), "session_schema") {
		t.Fatalf("expected session_schema, got %v", err)
	}

	// 4. Invalid wss scheme
	err = runWithResp(map[string]any{
		"game_info":      map[string]any{"game_id": "g1"},
		"anchor_info":    map[string]any{"room_id": c.Subscription.RoomID},
		"websocket_info": map[string]any{"auth_body": "auth", "wss_link": []string{"ws://127.0.0.1:1/sub"}},
	})
	if err == nil || !strings.Contains(err.Error(), "invalid_wss") {
		t.Fatalf("expected invalid_wss, got %v", err)
	}

	// 5. Socket connect failure
	err = runWithResp(map[string]any{
		"game_info":      map[string]any{"game_id": "g1"},
		"anchor_info":    map[string]any{"room_id": c.Subscription.RoomID},
		"websocket_info": map[string]any{"auth_body": "auth", "wss_link": []string{"wss://127.0.0.1:1/sub"}},
	})
	if err == nil || !strings.Contains(err.Error(), "socket_connect") {
		t.Fatalf("expected socket_connect, got %v", err)
	}
}

func TestMQBridgeNilAndErrorBranches(t *testing.T) {
	// Nil bridge safety
	var nilBridge *natsLiveBridge
	if nilBridge.Connected() {
		t.Fatal("nil bridge should not be connected")
	}
	nilBridge.RegisterHandler(1, func(context.Context, mqLiveEnvelope) error { return nil })
	nilBridge.UnregisterHandler(1)
	nilBridge.Start(context.Background())
	nilBridge.Close()
	if err := nilBridge.Publish(context.Background(), mqLiveEnvelope{}); err == nil {
		t.Fatal("nil bridge Publish should return error")
	}

	// Disconnected bridge Publish, publishDLQ with nil js, logMQAckErr
	b := newNATSLiveBridge(MQConfig{Enabled: true, NatsURL: "nats://127.0.0.1:14222"}, nil)
	if err := b.Publish(context.Background(), mqLiveEnvelope{}); !errors.Is(err, nats.ErrDisconnected) {
		t.Fatalf("expected ErrDisconnected, got %v", err)
	}
	b.publishDLQ(context.Background(), mqLiveEnvelope{}, 1, errors.New("boom"))
	logMQAckErr("ack", errors.New("ack failed"))
	logMQAckErr("ack", nats.ErrConnectionClosed)
	logMQAckErr("ack", nil)

	// UnregisterHandler & fallback handler 0
	called := false
	b.RegisterHandler(0, func(context.Context, mqLiveEnvelope) error { called = true; return nil })
	b.RegisterHandler(42, func(context.Context, mqLiveEnvelope) error { return nil })
	b.UnregisterHandler(42)
	if fn := b.handlerFor(42); fn == nil {
		t.Fatal("expected fallback handler 0")
	} else {
		_ = fn(context.Background(), mqLiveEnvelope{})
		if !called {
			t.Fatal("fallback handler not invoked")
		}
	}

	// MQConfig.validate CA file errors
	if err := (MQConfig{Enabled: true, TLSCAFile: filepath.Join(t.TempDir(), "missing.pem")}).validate(); err == nil {
		t.Fatal("expected error for missing tls_ca_file")
	}
	if err := (MQConfig{Enabled: true, TLSCAFile: t.TempDir()}).validate(); err == nil {
		t.Fatal("expected error for dir tls_ca_file")
	}
}

func TestAwaitApprovalAndCLIAndDeploymentErrors(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	c := testConfig(t)

	// awaitApproval fast path when already approved for current boot
	if err := AtomicJSON(filepath.Join(root, "var/boot-approval.json"), Approval{Boot: "boot-test-1", Decision: "approved", At: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	if err := awaitApproval(context.Background(), root, c, "boot-test-1"); err != nil {
		t.Fatalf("already approved awaitApproval failed: %v", err)
	}

	// awaitApproval when declined for current boot -> cancels cleanly on ctx cancel
	if err := AtomicJSON(filepath.Join(root, "var/boot-approval.json"), Approval{Boot: "boot-test-1", Decision: "declined", At: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := awaitApproval(ctx, root, c, "boot-test-1"); err == nil {
		t.Fatal("expected ctx error for declined boot")
	}

	// cliPlatformImportSQLite errors
	if err := cliPlatformImportSQLite(context.Background(), Options{Root: root, Args: []string{"platform-import-sqlite"}}, c); err == nil {
		t.Fatal("expected usage error for sqlite mode")
	}

	// cliPlatformCheck sqlite happy path
	t.Setenv(c.Notification.Group.Webhook, "https://open.feishu.cn/open-apis/bot/v2/hook/cli")
	t.Setenv(c.Notification.Group.Secret, "sec")
	if err := cliPlatformCheck(context.Background(), root, c); err != nil {
		t.Fatalf("cliPlatformCheck sqlite failed: %v", err)
	}

	// cliPlatformCheck with bad redis cache URL
	cRedis := c
	cRedis.Platform.Cache = "redis"
	cRedis.Platform.Redis.URLEnv = "TEST_BAD_REDIS_URL"
	t.Setenv("TEST_BAD_REDIS_URL", "://invalid")
	if err := cliPlatformCheck(context.Background(), root, cRedis); err == nil {
		t.Fatal("expected error for invalid redis URL")
	}

	// cliProbe with fake HTTP Transport (multi-room partial failure + single room)
	h := NewHTTP()
	h.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		if strings.Contains(r.URL.RawQuery, "999") {
			rec.WriteHeader(http.StatusInternalServerError)
			return rec.Result(), nil
		}
		rec.Header().Set("Content-Type", "application/json")
		_, _ = rec.Write([]byte(`{"code":0,"data":{"room_id":1616,"short_id":1616,"live_status":0,"title":"t","live_time":0,"uname":"u"}}`))
		return rec.Result(), nil
	})
	cMulti := c
	cMulti.Subscription.Rooms = []RoomSpec{{RoomID: 1616, Alias: "a"}, {RoomID: 999, Alias: "b"}}
	if err := cliProbe(context.Background(), cMulti, h); err == nil {
		t.Fatal("expected error when one of two rooms fails probe")
	}
	if err := cliProbe(context.Background(), c, h); err != nil {
		t.Fatalf("single room probe failed: %v", err)
	}

	// Deployment invalid side / action & AssertStopped with corrupt status
	if err := Service(context.Background(), root, "bogus", "start"); err == nil {
		t.Fatal("expected error for bogus side")
	}
	if err := Service(context.Background(), root, "local", "bogus"); err == nil {
		t.Fatal("expected error for bogus action")
	}
	if err := os.WriteFile(filepath.Join(root, "var/status.json"), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := AssertStopped(root); err == nil {
		t.Fatal("expected AssertStopped error on corrupt status.json")
	}
}
