package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	transcript "github.com/EthanShen10086/bilibili-live-monitor-trpc-go/api/transcript/v1"

	"trpc.group/trpc-go/trpc-go/codec"
)

// ---------- security / redaction ----------

func TestRedactSecretsCoversCredentialShapes(t *testing.T) {
	cases := []struct {
		in     string
		leaked string
	}{
		{"cookie: SESSDATA=abc123def; bili_jct=fff111; DedeUserID=42", "abc123def"},
		{"GET failed https://open.feishu.cn/open-apis/bot/v2/" + "hook/1234abcd-5678-efgh", "1234abcd-5678-efgh"},
		{"rpc error: Authorization: Bearer abcdef123456", "abcdef123456"},
		{"app_secret: verysecretvalue", "verysecretvalue"},
		{"api_key=AK" + "IA1234567890", "AK" + "IA1234567890"},
		{`{"app_secret": "jsonsecret"}`, "jsonsecret"},
		{"TRANSCRIPT_API_" + "TOKEN = tok_value_123", "tok_value_123"},
		{"password: hunter2secret", "hunter2secret"},
		{"push rejected token " + "gh" + "p_abcdefghijklmnopqrstuvwxyz0123", "" + "gh" + "p_abcdefghijklmnopqrstuvwxyz0123"},
	}
	for _, c := range cases {
		got := RedactSecrets(c.in)
		if strings.Contains(got, c.leaked) {
			t.Errorf("secret leaked: %q -> %q", c.in, got)
		}
		if !strings.Contains(got, "redacted") {
			t.Errorf("no redaction marker: %q -> %q", c.in, got)
		}
	}
	for _, keep := range []string{"Bilibili: 429", "HTTP: network_or_timeout", "token: $TRANSCRIPT_API_TOKEN"} {
		if got := RedactSecrets(keep); got != keep {
			t.Errorf("harmless text changed: %q -> %q", keep, got)
		}
	}
}

func TestJSONLoggerRedactsFatalErrorText(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf)
	secret := "https://open.feishu.cn/open-apis/bot/v2/" + "hook/fatal-hook-secret"
	logger.Error("command_failed", "error", SafeLogReason(errors.New("dial "+secret+" Authorization: Bearer fatalbearer99")))
	got := buf.String()
	if !strings.Contains(got, `"msg":"command_failed"`) {
		t.Fatalf("expected structured JSON log, got %s", got)
	}
	for _, leak := range []string{"fatal-hook-secret", "fatalbearer99"} {
		if strings.Contains(got, leak) {
			t.Fatalf("fatal log leaked %q: %s", leak, got)
		}
	}
	buf.Reset()
	logger.With("token", "withattr-secret").Error("startup", slog.String("webhook", secret))
	got = buf.String()
	for _, leak := range []string{"withattr-secret", "fatal-hook-secret"} {
		if strings.Contains(got, leak) {
			t.Fatalf("handler leaked %q: %s", leak, got)
		}
	}
}

func TestEventLogRedactsStructuredDetailsRecursively(t *testing.T) {
	root := t.TempDir()
	Event(root, "detector_error", "upstream said SESSDATA=topsecretcookie")
	Event(root, "notification_error", map[string]any{
		"outer": map[string]any{
			"list":   []any{"Authorization: Bearer nestedbearer99", map[string]any{"app_secret": "deepsecret"}},
			"token":  "maptoken123",
			"reason": "webhook https://open.feishu.cn/open-apis/bot/v2/" + "hook/aaaabbbb-cccc rejected",
		},
		"room": 11163068,
	})
	Event(root, "notification_error", errors.New("feishu app_secret: errsecret"))
	b, err := os.ReadFile(filepath.Join(root, "var/events.log"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(b)
	for _, leak := range []string{"topsecretcookie", "nestedbearer99", "deepsecret", "maptoken123", "aaaabbbb-cccc", "errsecret"} {
		if strings.Contains(text, leak) {
			t.Errorf("events.log leaked %q:\n%s", leak, text)
		}
	}
	if !strings.Contains(text, "11163068") {
		t.Errorf("non-secret fields must be preserved:\n%s", text)
	}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		var v map[string]any
		if json.Unmarshal([]byte(line), &v) != nil {
			t.Errorf("invalid JSON line: %s", line)
		}
	}
}

func TestStatusRedactsErrorFieldsOnWriteAndRead(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "var/status.json")
	w := StatusWriter{File: file}
	s := Status{Running: true, LastError: "GET failed Cookie: SESSDATA=statuscookie", NotificationError: "app_secret: notifysecret", QueueError: "Authorization: Bearer queuebearer"}
	if err := w.Report(&s, time.Now(), true); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(file)
	// Legacy/unredacted file written by an older build must still be masked on read.
	legacy := Status{Running: true, LastError: "SESSDATA=legacycookie", Updated: time.Now().UnixMilli()}
	if err := AtomicJSON(file, legacy); err != nil {
		t.Fatal(err)
	}
	got, err := ReadStatus(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"statuscookie", "notifysecret", "queuebearer", "legacycookie"} {
		if strings.Contains(string(raw), leak) || strings.Contains(got.LastError, leak) {
			t.Errorf("status leaked %q; file=%s read=%+v", leak, raw, got)
		}
	}
	if s.LastError != "GET failed Cookie: SESSDATA=statuscookie" {
		t.Errorf("Report must not mutate caller status: %q", s.LastError)
	}
}

// ---------- crash / panic recovery ----------

func TestRecoverAndLogSwallowsPanics(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer recoverAndLog("test_component")
		panic("boom SESSDATA=paniccookie")
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recoverAndLog did not return")
	}
}

type panickingTranscript struct {
	recordingTranscript
	calls chan struct{}
}

func (p *panickingTranscript) StartLiveJob(ctx context.Context, o Observation) error {
	p.calls <- struct{}{}
	panic("transcript client panic")
}

func TestTranscriptDispatcherSurvivesClientPanic(t *testing.T) {
	client := &panickingTranscript{recordingTranscript: *newRecordingTranscript(), calls: make(chan struct{}, 4)}
	d := startTranscriptDispatcher(context.Background(), Config{}, client)
	d.Observe(Observation{RoomID: 1, Live: true, Start: "s1"})
	select {
	case <-client.calls:
	case <-time.After(2 * time.Second):
		t.Fatal("start not attempted")
	}
	d.Observe(Observation{RoomID: 1, Live: false})
	d.Observe(Observation{RoomID: 1, Live: true, Start: "s2"})
	select {
	case <-client.calls:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher loop died after panic")
	}
	d.Close()
}

// ---------- trace_id propagation ----------

type traceCapturingService struct {
	mockTranscriptService
	traces chan string
}

func (m *traceCapturingService) StartLiveJob(ctx context.Context, req *transcript.StartLiveJobRequest) (*transcript.JobResponse, error) {
	m.traces <- metadataValue(ctx, "trace_id") + "|" + metadataValue(ctx, "traceparent")
	return m.mockTranscriptService.StartLiveJob(ctx, req)
}

func (m *traceCapturingService) StopLiveJob(ctx context.Context, req *transcript.StopLiveJobRequest) (*transcript.JobResponse, error) {
	m.traces <- metadataValue(ctx, "trace_id") + "|" + metadataValue(ctx, "traceparent")
	return m.mockTranscriptService.StopLiveJob(ctx, req)
}

func TestTranscriptCallsPropagateSharedTraceID(t *testing.T) {
	svc := &traceCapturingService{traces: make(chan string, 4)}
	addr, stop := startMockTranscriptServer(t, svc)
	defer stop()
	client := newTranscriptClient(TranscriptConfig{Enabled: true, Target: "ip://" + addr, TimeoutSeconds: 5})
	d := startTranscriptDispatcher(context.Background(), Config{}, client)
	defer d.Close()
	d.Observe(Observation{RoomID: 11163068, Live: true, Start: "2026-12-23T12:00:00.000Z"})
	var start string
	select {
	case start = <-svc.traces:
	case <-time.After(3 * time.Second):
		t.Fatal("StartLiveJob not received")
	}
	d.Observe(Observation{RoomID: 11163068, Live: false})
	var stopTrace string
	select {
	case stopTrace = <-svc.traces:
	case <-time.After(3 * time.Second):
		t.Fatal("StopLiveJob not received")
	}
	startID, startTP, _ := strings.Cut(start, "|")
	stopID, _, _ := strings.Cut(stopTrace, "|")
	if len(startID) != 32 || NormalizeTraceID(startID) != startID {
		t.Fatalf("missing/invalid trace_id metadata on StartLiveJob: %q", start)
	}
	if !strings.HasPrefix(startTP, "00-"+startID+"-") {
		t.Fatalf("traceparent does not carry trace id: %q", startTP)
	}
	if startID != stopID {
		t.Fatalf("start/stop trace mismatch: %q vs %q", startID, stopID)
	}
}

func TestNormalizeTraceIDRejectsInjection(t *testing.T) {
	if NormalizeTraceID("abc\nX: y") != "" || NormalizeTraceID(strings.Repeat("a", 65)) != "" {
		t.Fatal("invalid trace id accepted")
	}
	if NormalizeTraceID(" ABC ") != "abc" {
		t.Fatal("normalization failed")
	}
}

var _ = codec.Message

// ---------- extra redaction coverage: cookie keys, webhook, status fields ----------

func TestEventLogAndStatusRedactEveryCookieAndTokenField(t *testing.T) {
	root := t.TempDir()
	secrets := map[string]string{
		"SESSDATA":   "sess_value_aaa",
		"bili_jct":   "jct_value_bbb",
		"DedeUserID": "123456789",
	}
	Event(root, "detector_error", "Cookie: SESSDATA=sess_value_aaa; bili_jct=jct_value_bbb; DedeUserID=123456789; buvid3=buvid_ccc")
	Event(root, "notification_error", map[string]any{
		"cookie": map[string]any{"SESSDATA": "map_sess_ddd", "bili_jct": "map_jct_eee"},
		"nested": []any{map[string]any{"api_key": "nested_api_fff", "Authorization": "Bearer nested_bearer_ggg"}},
		"hook":   "https://open.larksuite.com/open-apis/bot/v2/" + "hook/llll-mmmm-nnnn",
	})
	b, err := os.ReadFile(filepath.Join(root, "var/events.log"))
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"sess_value_aaa", "jct_value_bbb", "123456789", "buvid_ccc", "map_sess_ddd", "map_jct_eee", "nested_api_fff", "nested_bearer_ggg", "llll-mmmm-nnnn"} {
		if strings.Contains(string(b), leak) {
			t.Errorf("events.log leaked %q:\n%s", leak, b)
		}
	}

	file := filepath.Join(root, "var/status.json")
	w := StatusWriter{File: file}
	s := Status{
		Running:           true,
		LastError:         "cookie SESSDATA=" + secrets["SESSDATA"] + "; bili_jct=" + secrets["bili_jct"] + "; DedeUserID=" + secrets["DedeUserID"],
		NotificationError: "POST https://open.feishu.cn/open-apis/bot/v2/" + "hook/hook-uuid-ooo failed api_key=api_ppp",
		QueueError:        "Bearer bearer_qqq token=tok_rrr",
	}
	if err := w.Report(&s, time.Now(), true); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(file)
	got, err := ReadStatus(root)
	if err != nil {
		t.Fatal(err)
	}
	joined := string(raw) + got.LastError + got.NotificationError + got.QueueError
	for _, leak := range []string{"sess_value_aaa", "jct_value_bbb", "123456789", "hook-uuid-ooo", "api_ppp", "bearer_qqq", "tok_rrr"} {
		if strings.Contains(joined, leak) {
			t.Errorf("status leaked %q; file=%s read=%+v", leak, raw, got)
		}
	}
	if !strings.Contains(string(raw), "redacted") {
		t.Errorf("status.json missing redaction marker: %s", raw)
	}
}
