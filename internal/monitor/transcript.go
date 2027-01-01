package monitor

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	transcript "github.com/EthanShen10086/bilibili-live-monitor-trpc-go/api/transcript/v1"

	"trpc.group/trpc-go/trpc-go/client"
	trpcTransport "trpc.group/trpc-go/trpc-go/transport"
)

const (
	defaultTranscriptTarget         = "ip://127.0.0.1:19049"
	defaultTranscriptTimeoutSeconds = 15
	transcriptQueueSize             = 16
	transcriptAuthMetadataKey       = "authorization"
	transcriptTokenEnv              = "TRANSCRIPT_API_TOKEN"
)

// LiveTranscript starts and stops remote live transcription jobs.
// Implementations must be safe for concurrent use. Failures are logged by the
// dispatcher and must never affect Feishu notification delivery.
type LiveTranscript interface {
	StartLiveJob(context.Context, Observation) error
	StopLiveJob(context.Context, int64) error
}

type noopTranscript struct{}

func (noopTranscript) StartLiveJob(context.Context, Observation) error { return nil }
func (noopTranscript) StopLiveJob(context.Context, int64) error        { return nil }

type trpcTranscriptClient struct {
	proxy   transcript.TranscriptServiceClientProxy
	timeout time.Duration
	token   string
}

func newTranscriptClient(c TranscriptConfig) LiveTranscript {
	if !c.Enabled {
		return noopTranscript{}
	}
	timeout := c.timeout()
	return &trpcTranscriptClient{
		proxy: transcript.NewTranscriptServiceClientProxy(
			client.WithTarget(c.target()),
			client.WithProtocol("trpc"),
			client.WithNetwork("tcp"),
			client.WithTimeout(timeout),
			client.WithTransport(trpcTransport.DefaultClientTransport),
		),
		timeout: timeout,
		token:   strings.TrimSpace(os.Getenv(transcriptTokenEnv)),
	}
}

// callOptions attaches the optional bearer token and, when present, the
// trace id of the live session so the transcript service can correlate
// StartLiveJob/StopLiveJob with its own job logs.
func (c *trpcTranscriptClient) callOptions(ctx context.Context) []client.Option {
	var opts []client.Option
	if c.token != "" {
		opts = append(opts, client.WithMetaData(transcriptAuthMetadataKey, []byte("Bearer "+c.token)))
	}
	if id := TraceIDFromContext(ctx); id != "" {
		for _, key := range TraceMetadataKeys {
			opts = append(opts, client.WithMetaData(key, []byte(id)))
		}
		if tp := Traceparent(id); tp != "" {
			opts = append(opts, client.WithMetaData("traceparent", []byte(tp)))
		}
	}
	return opts
}

func (c *trpcTranscriptClient) StartLiveJob(ctx context.Context, o Observation) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	rsp, err := c.proxy.StartLiveJob(ctx, &transcript.StartLiveJobRequest{
		RoomId:        o.RoomID,
		DisplayName:   o.DisplayName,
		Title:         o.Title,
		LiveTime:      o.Start,
		SourceEventId: liveSourceEventID(o.RoomID, o.Start),
	}, c.callOptions(ctx)...)
	if err != nil {
		return err
	}
	if rsp == nil || !rsp.GetOk() {
		msg := "empty response"
		if rsp != nil && rsp.GetError() != "" {
			msg = rsp.GetError()
		}
		return fmt.Errorf("transcript StartLiveJob rejected: %s", msg)
	}
	return nil
}

func (c *trpcTranscriptClient) StopLiveJob(ctx context.Context, roomID int64) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	rsp, err := c.proxy.StopLiveJob(ctx, &transcript.StopLiveJobRequest{RoomId: roomID}, c.callOptions(ctx)...)
	if err != nil {
		return err
	}
	if rsp == nil || !rsp.GetOk() {
		msg := "empty response"
		if rsp != nil && rsp.GetError() != "" {
			msg = rsp.GetError()
		}
		return fmt.Errorf("transcript StopLiveJob rejected: %s", msg)
	}
	return nil
}

func liveSourceEventID(roomID int64, liveTime string) string {
	return fmt.Sprintf("live-%d-%s", roomID, liveTime)
}

type transcriptEvent struct {
	start   bool
	obs     Observation
	traceID string
}

// transcriptDispatcher serializes Start/Stop RPCs off the notification loop.
type transcriptDispatcher struct {
	client       LiveTranscript
	observer     Observer
	timeout      time.Duration
	maxRetries   int
	retryBackoff time.Duration
	events       chan transcriptEvent
	cancel       context.CancelFunc
	done         chan struct{}
	mu           sync.Mutex
	live         map[int64]bool
	started      map[int64]bool
	starting     map[int64]bool
	// traces keeps one trace id per live session so StartLiveJob and the
	// matching StopLiveJob share it across the transcript service boundary.
	traces map[int64]string
}

func startTranscriptDispatcher(parent context.Context, c Config, injected LiveTranscript) *transcriptDispatcher {
	client := injected
	if client == nil {
		client = newTranscriptClient(c.Transcript)
	}
	if client == nil {
		client = noopTranscript{}
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	d := &transcriptDispatcher{
		client:       client,
		timeout:      c.Transcript.timeout(),
		maxRetries:   2,
		retryBackoff: 500 * time.Millisecond,
		events:       make(chan transcriptEvent, transcriptQueueSize),
		cancel:       cancel,
		done:         make(chan struct{}),
		live:         map[int64]bool{},
		started:      map[int64]bool{},
		starting:     map[int64]bool{},
		traces:       map[int64]string{},
	}
	go d.loop(ctx)
	return d
}

func (d *transcriptDispatcher) Observe(o Observation) {
	if d == nil {
		return
	}
	d.mu.Lock()
	prevLive, seen := d.live[o.RoomID]
	d.live[o.RoomID] = o.Live
	needStart := o.Live && (!seen || !prevLive || (!d.started[o.RoomID] && !d.starting[o.RoomID]))
	needStop := !o.Live && seen && prevLive
	if needStart {
		d.started[o.RoomID] = false
		d.starting[o.RoomID] = true
	}
	if needStop {
		d.started[o.RoomID] = false
		d.starting[o.RoomID] = false
	}
	traceID := d.traces[o.RoomID]
	if needStart || traceID == "" {
		if needStart || needStop {
			traceID = NewTraceID()
			d.traces[o.RoomID] = traceID
		}
	}
	d.mu.Unlock()
	if needStart {
		d.enqueue(transcriptEvent{start: true, obs: o, traceID: traceID})
	}
	if needStop {
		d.enqueue(transcriptEvent{obs: o, traceID: traceID})
	}
}

func transcriptAction(start bool) string {
	if start {
		return "start"
	}
	return "stop"
}

func (d *transcriptDispatcher) enqueue(ev transcriptEvent) {
	select {
	case d.events <- ev:
	default:
		recordRPCDispatch(d.observer, transcriptAction(ev.start), "dropped")
		slog.Error("transcript_queue_full", "room_id", ev.obs.RoomID, "start", ev.start)
	}
}

func (d *transcriptDispatcher) loop(ctx context.Context) {
	defer close(d.done)
	defer recoverAndLog("transcript_dispatcher")
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-d.events:
			if !ok {
				return
			}
			d.safeHandle(ctx, ev)
		}
	}
}

// safeHandle isolates panics to a single Start/Stop event so the dispatcher
// keeps serving later live sessions instead of dying silently.
func (d *transcriptDispatcher) safeHandle(ctx context.Context, ev transcriptEvent) {
	defer recoverAndLog("transcript_dispatch")
	d.handle(ctx, ev)
}

func (d *transcriptDispatcher) invokeOnce(ctx context.Context, ev transcriptEvent, traceID string) error {
	callCtx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	callCtx = WithTraceID(callCtx, traceID)
	if ev.start {
		return d.client.StartLiveJob(callCtx, ev.obs)
	}
	return d.client.StopLiveJob(callCtx, ev.obs.RoomID)
}

func (d *transcriptDispatcher) handle(ctx context.Context, ev transcriptEvent) {
	traceID := ev.traceID
	if traceID == "" {
		traceID = NewTraceID()
	}
	action := transcriptAction(ev.start)
	maxAttempts := 1 + max(0, d.maxRetries)
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = d.invokeOnce(ctx, ev, traceID)
		if err == nil {
			recordRPCDispatch(d.observer, action, "ok")
			break
		}
		if attempt+1 < maxAttempts && ctx.Err() == nil {
			recordRPCDispatch(d.observer, action, "retry")
			wait := d.retryBackoff * time.Duration(attempt+1)
			if wait > 0 {
				if pauseErr := Pause(ctx, wait); pauseErr != nil {
					err = pauseErr
					recordRPCDispatch(d.observer, action, "failed")
					break
				}
			}
			continue
		}
		recordRPCDispatch(d.observer, action, "failed")
	}
	if ev.start {
		d.mu.Lock()
		d.starting[ev.obs.RoomID] = false
		if err != nil {
			d.mu.Unlock()
			slog.Error("transcript_start_failed", "room_id", ev.obs.RoomID, "trace_id", traceID, "stage", "start_live_job", "error", RedactSecrets(err.Error()))
			return
		}
		slog.Info("transcript_start_sent", "room_id", ev.obs.RoomID, "trace_id", traceID)
		if d.live[ev.obs.RoomID] {
			d.started[ev.obs.RoomID] = true
		}
		d.mu.Unlock()
		return
	}
	if err != nil {
		slog.Error("transcript_stop_failed", "room_id", ev.obs.RoomID, "trace_id", traceID, "stage", "stop_live_job", "error", RedactSecrets(err.Error()))
		return
	}
	slog.Info("transcript_stop_sent", "room_id", ev.obs.RoomID, "trace_id", traceID)
}

func (d *transcriptDispatcher) Close() {
	if d == nil {
		return
	}
	d.cancel()
	select {
	case <-d.done:
	case <-time.After(d.timeout + time.Second):
		slog.Error("transcript_shutdown_timeout")
	}
}
