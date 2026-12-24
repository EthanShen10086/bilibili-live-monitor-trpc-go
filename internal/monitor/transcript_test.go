package monitor

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	transcript "github.com/EthanShen10086/bilibili-live-monitor-trpc-go/api/transcript/v1"

	"trpc.group/trpc-go/trpc-go/codec"
	"trpc.group/trpc-go/trpc-go/server"
	trpcTransport "trpc.group/trpc-go/trpc-go/transport"
)

type recordingTranscript struct {
	mu     sync.Mutex
	starts []Observation
	stops  []int64
	startC chan struct{}
	stopC  chan struct{}
	err    error
}

func newRecordingTranscript() *recordingTranscript {
	return &recordingTranscript{startC: make(chan struct{}, 8), stopC: make(chan struct{}, 8)}
}

func (r *recordingTranscript) StartLiveJob(_ context.Context, o Observation) error {
	r.mu.Lock()
	r.starts = append(r.starts, o)
	r.mu.Unlock()
	select {
	case r.startC <- struct{}{}:
	default:
	}
	return r.err
}

func (r *recordingTranscript) StopLiveJob(_ context.Context, roomID int64) error {
	r.mu.Lock()
	r.stops = append(r.stops, roomID)
	r.mu.Unlock()
	select {
	case r.stopC <- struct{}{}:
	default:
	}
	return r.err
}

func (r *recordingTranscript) snapshot() ([]Observation, []int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Observation(nil), r.starts...), append([]int64(nil), r.stops...)
}

type mockTranscriptService struct {
	mu       sync.Mutex
	starts   []*transcript.StartLiveJobRequest
	stops    []*transcript.StopLiveJobRequest
	auth     []string
	startHit chan struct{}
	stopHit  chan struct{}
}

func (m *mockTranscriptService) StartLiveJob(ctx context.Context, req *transcript.StartLiveJobRequest) (*transcript.JobResponse, error) {
	m.mu.Lock()
	m.starts = append(m.starts, protoCloneStart(req))
	m.auth = append(m.auth, metadataValue(ctx, transcriptAuthMetadataKey))
	m.mu.Unlock()
	select {
	case m.startHit <- struct{}{}:
	default:
	}
	return &transcript.JobResponse{Ok: true, Created: true}, nil
}

func (m *mockTranscriptService) StopLiveJob(ctx context.Context, req *transcript.StopLiveJobRequest) (*transcript.JobResponse, error) {
	m.mu.Lock()
	m.stops = append(m.stops, &transcript.StopLiveJobRequest{RoomId: req.GetRoomId()})
	m.auth = append(m.auth, metadataValue(ctx, transcriptAuthMetadataKey))
	m.mu.Unlock()
	select {
	case m.stopHit <- struct{}{}:
	default:
	}
	return &transcript.JobResponse{Ok: true}, nil
}

func (m *mockTranscriptService) SubmitVideoJob(context.Context, *transcript.SubmitVideoJobRequest) (*transcript.JobResponse, error) {
	return &transcript.JobResponse{Ok: true}, nil
}

func (m *mockTranscriptService) SubmitFileJob(context.Context, *transcript.SubmitFileJobRequest) (*transcript.JobResponse, error) {
	return &transcript.JobResponse{Ok: true}, nil
}

func (m *mockTranscriptService) GetJob(context.Context, *transcript.GetJobRequest) (*transcript.JobResponse, error) {
	return &transcript.JobResponse{Ok: true}, nil
}

func (m *mockTranscriptService) ListJobs(context.Context, *transcript.ListJobsRequest) (*transcript.ListJobsResponse, error) {
	return &transcript.ListJobsResponse{}, nil
}

func protoCloneStart(req *transcript.StartLiveJobRequest) *transcript.StartLiveJobRequest {
	return &transcript.StartLiveJobRequest{
		RoomId:        req.GetRoomId(),
		DisplayName:   req.GetDisplayName(),
		Title:         req.GetTitle(),
		LiveTime:      req.GetLiveTime(),
		SourceEventId: req.GetSourceEventId(),
	}
}

func metadataValue(ctx context.Context, key string) string {
	md := codec.Message(ctx).ServerMetaData()
	if md == nil {
		return ""
	}
	if v, ok := md[key]; ok {
		return string(v)
	}
	return ""
}

func startMockTranscriptServer(t *testing.T, impl transcript.TranscriptService) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err = ln.Close(); err != nil {
		t.Fatal(err)
	}
	svc := server.New(
		server.WithServiceName(transcript.TranscriptServiceServer_ServiceDescName),
		server.WithProtocol("trpc"),
		server.WithNetwork("tcp"),
		server.WithAddress(addr),
		server.WithTransport(trpcTransport.DefaultServerTransport),
	)
	transcript.RegisterTranscriptService(svc, impl)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = svc.Serve()
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, dialErr := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return addr, func() {
		_ = svc.Close(nil)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}
}

func TestTRPCClientTalksToMockTranscriptServer(t *testing.T) {
	mock := &mockTranscriptService{startHit: make(chan struct{}, 1), stopHit: make(chan struct{}, 1)}
	addr, stop := startMockTranscriptServer(t, mock)
	defer stop()
	t.Setenv(transcriptTokenEnv, "unit-transcript-token")
	client := newTranscriptClient(TranscriptConfig{Enabled: true, Target: "ip://" + addr, TimeoutSeconds: 2})
	obs := Observation{RoomID: 11163068, DisplayName: "anchor", Title: "hello", Start: "2026-10-04T12:00:00.000Z", Live: true}
	if err := client.StartLiveJob(context.Background(), obs); err != nil {
		t.Fatal(err)
	}
	if err := client.StopLiveJob(context.Background(), obs.RoomID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-mock.startHit:
	case <-time.After(2 * time.Second):
		t.Fatal("StartLiveJob not received")
	}
	select {
	case <-mock.stopHit:
	case <-time.After(2 * time.Second):
		t.Fatal("StopLiveJob not received")
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.starts) != 1 || mock.starts[0].GetRoomId() != obs.RoomID || mock.starts[0].GetDisplayName() != "anchor" || mock.starts[0].GetTitle() != "hello" || mock.starts[0].GetLiveTime() != obs.Start || mock.starts[0].GetSourceEventId() != liveSourceEventID(obs.RoomID, obs.Start) {
		t.Fatal(mock.starts)
	}
	if len(mock.stops) != 1 || mock.stops[0].GetRoomId() != obs.RoomID {
		t.Fatal(mock.stops)
	}
	if len(mock.auth) != 2 || mock.auth[0] != "Bearer unit-transcript-token" || mock.auth[1] != "Bearer unit-transcript-token" {
		t.Fatal(mock.auth)
	}
}

func TestTRPCClientOmitsAuthorizationWhenTokenEmpty(t *testing.T) {
	mock := &mockTranscriptService{startHit: make(chan struct{}, 1), stopHit: make(chan struct{}, 1)}
	addr, stop := startMockTranscriptServer(t, mock)
	defer stop()
	t.Setenv(transcriptTokenEnv, "")
	client := newTranscriptClient(TranscriptConfig{Enabled: true, Target: "ip://" + addr, TimeoutSeconds: 2})
	if err := client.StartLiveJob(context.Background(), Observation{RoomID: 1, Live: true, Start: "s"}); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.auth) != 1 || mock.auth[0] != "" {
		t.Fatal(mock.auth)
	}
}

func TestTranscriptDispatcherLiveThenOffline(t *testing.T) {
	rec := newRecordingTranscript()
	d := startTranscriptDispatcher(context.Background(), Config{Transcript: TranscriptConfig{TimeoutSeconds: 2}}, rec)
	defer d.Close()
	live := Observation{RoomID: 1616, Live: true, Title: "hello", Start: "2026-10-04T12:00:00.000Z", DisplayName: "anchor"}
	d.Observe(live)
	select {
	case <-rec.startC:
	case <-time.After(2 * time.Second):
		t.Fatal("missing StartLiveJob")
	}
	d.Observe(live)
	d.Observe(Observation{RoomID: 1616, Live: false, Title: "hello"})
	select {
	case <-rec.stopC:
	case <-time.After(2 * time.Second):
		t.Fatal("missing StopLiveJob")
	}
	starts, stops := rec.snapshot()
	if len(starts) != 1 || starts[0].RoomID != 1616 || starts[0].Title != "hello" {
		t.Fatal(starts)
	}
	if len(stops) != 1 || stops[0] != 1616 {
		t.Fatal(stops)
	}
}

func TestTranscriptDisabledAndUnreachableStayNonBlocking(t *testing.T) {
	disabled := newTranscriptClient(TranscriptConfig{})
	if _, ok := disabled.(noopTranscript); !ok {
		t.Fatal("disabled transcript constructed a client")
	}
	client := newTranscriptClient(TranscriptConfig{Enabled: true, Target: "ip://127.0.0.1:1", TimeoutSeconds: 1})
	start := time.Now()
	if err := client.StartLiveJob(context.Background(), Observation{RoomID: 1, Live: true}); err == nil {
		t.Fatal("unreachable transcript succeeded")
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("unreachable transcript exceeded timeout")
	}
}

func TestTranscriptConfigDefaultsAndValidation(t *testing.T) {
	c := testConfig(t)
	if c.Transcript.Enabled {
		t.Fatal("transcript enabled by default")
	}
	c.applyTranscriptDefaults()
	if c.Transcript.Target != defaultTranscriptTarget || c.Transcript.TimeoutSeconds != 15 {
		t.Fatal(c.Transcript)
	}
	c.Transcript.Enabled = true
	c.Transcript.TimeoutSeconds = 0
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Transcript.TimeoutSeconds = 121
	if err := c.Validate(); err == nil {
		t.Fatal("invalid timeout accepted")
	}
}

func TestWorkerLiveOfflineTriggersTranscriptWithoutBlockingFeishu(t *testing.T) {
	c := activeConfig(t)
	one := 1
	c.Detector.Polling.IntervalMinutes = nil
	c.Detector.Polling.Interval = &one
	noEnd := false
	c.Notification.NotifyLiveEnd = &noEnd // this test counts live-start deliveries only
	c.Transcript = TranscriptConfig{Enabled: true, Target: defaultTranscriptTarget, TimeoutSeconds: 2}
	rec := newRecordingTranscript()
	var live atomic.Bool
	live.Store(true)
	var sends atomic.Int32
	releaseSend := make(chan struct{})
	deps := Dependencies{
		Detector: testDetector(func(context.Context, Config) (Observation, error) {
			if live.Load() {
				return Observation{RoomID: 11163068, Live: true, Title: "hello", Start: "2026-10-04T12:00:00.000Z", DisplayName: "anchor", At: time.Now().UnixMilli()}, nil
			}
			return Observation{RoomID: 11163068, Live: false, Title: "hello", At: time.Now().UnixMilli()}, nil
		}),
		Notifier: testNotifier(func(ctx context.Context, _, _ string) error {
			select {
			case <-releaseSend:
			case <-ctx.Done():
				return ctx.Err()
			}
			sends.Add(1)
			return nil
		}),
		Transcript: rec,
	}
	root := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- RunWithDependencies(ctx, root, c, NewHTTP(), deps) }()
	select {
	case <-rec.startC:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("StartLiveJob not triggered", <-done)
	}
	live.Store(false)
	select {
	case <-rec.stopC:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("StopLiveJob not triggered")
	}
	close(releaseSend)
	deadline := time.Now().Add(3 * time.Second)
	for sends.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if sends.Load() != 1 {
		cancel()
		t.Fatal("Feishu delivery blocked or skipped", sends.Load())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	starts, stops := rec.snapshot()
	if len(starts) < 1 || starts[0].RoomID != 11163068 || starts[0].Start != "2026-10-04T12:00:00.000Z" {
		t.Fatal(starts)
	}
	if len(stops) < 1 || stops[0] != 11163068 {
		t.Fatal(stops)
	}
}

func TestWorkerUnreachableTranscriptDoesNotBlockFeishu(t *testing.T) {
	c := activeConfig(t)
	one := 1
	c.Detector.Polling.IntervalMinutes = nil
	c.Detector.Polling.Interval = &one
	c.Transcript = TranscriptConfig{Enabled: true, Target: "ip://127.0.0.1:1", TimeoutSeconds: 1}
	var sends atomic.Int32
	deps := Dependencies{
		Detector: testDetector(func(context.Context, Config) (Observation, error) {
			return Observation{RoomID: 11163068, Live: true, Title: "hello", Start: "2026-10-04T12:00:00.000Z", At: time.Now().UnixMilli()}, nil
		}),
		Notifier: testNotifier(func(context.Context, string, string) error {
			sends.Add(1)
			return nil
		}),
	}
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- RunWithDependencies(ctx, root, c, NewHTTP(), deps) }()
	deadline := time.Now().Add(3 * time.Second)
	for sends.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	err := <-done
	if sends.Load() != 1 {
		t.Fatal("unreachable transcript blocked Feishu", sends.Load(), err)
	}
}

func TestWorkerDisabledTranscriptDoesNotCallRemote(t *testing.T) {
	c := activeConfig(t)
	c.Transcript.Enabled = false
	var sends atomic.Int32
	deps := Dependencies{
		Detector: testDetector(func(context.Context, Config) (Observation, error) {
			return Observation{RoomID: 11163068, Live: true, Title: "hello", Start: "session", At: time.Now().UnixMilli()}, nil
		}),
		Notifier: testNotifier(func(context.Context, string, string) error {
			sends.Add(1)
			return nil
		}),
	}
	root := t.TempDir()
	if err := runUntilStatusDeps(t, root, c, deps, func(s Status) bool { return s.LastSent > 0 }); err != nil {
		t.Fatal(err)
	}
	if sends.Load() != 1 {
		t.Fatal(sends.Load())
	}
}

func runUntilStatusDeps(t *testing.T, root string, c Config, deps Dependencies, reached func(Status) bool) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- RunWithDependencies(ctx, root, c, NewHTTP(), deps) }()
	timer := time.NewTicker(20 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case err := <-done:
			if err == nil {
				return fmt.Errorf("worker stopped before expected persisted state")
			}
			return err
		case <-ctx.Done():
			<-done
			return fmt.Errorf("expected worker state timed out")
		case <-timer.C:
			state, err := ReadStatus(root)
			if err == nil && state.Running && reached(state) {
				cancel()
				return <-done
			}
		}
	}
}
