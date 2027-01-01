// Package observability provides bounded-cardinality metrics and optional OTLP traces.
package observability

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

var (
	_ monitor.MetricsObserver   = (*Telemetry)(nil)
	_ monitor.MQMetricsObserver = (*Telemetry)(nil)
)

type Telemetry struct {
	Registry                                                           *prometheus.Registry
	operations                                                         *prometheus.CounterVec
	duration                                                           *prometheus.HistogramVec
	queue                                                              *prometheus.GaugeVec
	state                                                              *prometheus.GaugeVec
	pendingJobs                                                        prometheus.Gauge
	publishToPush                                                      *prometheus.HistogramVec
	pollDuration                                                       prometheus.Histogram
	biliAPIRequests                                                    *prometheus.CounterVec
	biliAPIDuration                                                    *prometheus.HistogramVec
	biliRiskEvents                                                     *prometheus.CounterVec
	biliRiskBackoff                                                    prometheus.Gauge
	feishuRequests                                                     *prometheus.CounterVec
	feishuDuration                                                     prometheus.Histogram
	notifications                                                      *prometheus.CounterVec
	rpcDispatches                                                      *prometheus.CounterVec
	pollOutcomes                                                       *prometheus.CounterVec
	blindSpotSeconds                                                   prometheus.Gauge
	mqConnected                                                        prometheus.Gauge
	mqMessages                                                         *prometheus.CounterVec
	processStartTime                                                   prometheus.Gauge
	lastProgress, lastObservation, lastSent, leadership, oldestPending prometheus.Gauge
	rss                                                                rssCache
	mu                                                                 sync.Mutex
	tracer                                                             trace.Tracer
	provider                                                           *sdktrace.TracerProvider
}

func New(ctx context.Context, c monitor.Config) (*Telemetry, error) {
	t := &Telemetry{Registry: prometheus.NewRegistry(), tracer: noop.NewTracerProvider().Tracer("live-monitor")}
	t.registerCoreMetrics()
	t.registerDomainMetrics()
	t.initDefaultSeries()
	t.registerBuildInfo()
	if c.Observability.Tracing {
		if err := t.initTracing(ctx, c); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func (t *Telemetry) registerCoreMetrics() {
	t.operations = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "live_monitor_operations_total", Help: "Completed operations by fixed operation and result."}, []string{"operation", "result"})
	t.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "live_monitor_operation_duration_seconds", Help: "Operation attempt duration.", Buckets: []float64{.05, .1, .5, 1, 2, 5, 10, 20, 40}}, []string{"operation"})
	t.queue = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "live_monitor_jobs", Help: "Durable subscription jobs by state."}, []string{"state"})
	t.state = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "live_monitor_health", Help: "Current process, readiness and business health."}, []string{"kind"})
	t.pendingJobs = prometheus.NewGauge(prometheus.GaugeOpts{Name: "live_monitor_pending_jobs", Help: "Pending unsent durable notification jobs."})
	t.oldestPending = prometheus.NewGauge(prometheus.GaugeOpts{Name: "live_monitor_oldest_pending_timestamp_seconds", Help: "Oldest pending observation; zero when the durable queue is empty."})
	t.lastProgress = prometheus.NewGauge(prometheus.GaugeOpts{Name: "live_monitor_last_progress_timestamp_seconds", Help: "Last scheduling progress timestamp."})
	t.lastObservation = prometheus.NewGauge(prometheus.GaugeOpts{Name: "live_monitor_last_observation_timestamp_seconds", Help: "Last successful observation timestamp."})
	t.lastSent = prometheus.NewGauge(prometheus.GaugeOpts{Name: "live_monitor_last_sent_timestamp_seconds", Help: "Last notification accepted and committed."})
	t.leadership = prometheus.NewGauge(prometheus.GaugeOpts{Name: "live_monitor_leadership", Help: "Whether this process owns the detector lease."})
	t.Registry.MustRegister(
		t.operations, t.duration, t.queue, t.state, t.pendingJobs,
		t.lastProgress, t.lastObservation, t.lastSent, t.leadership, t.oldestPending,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
}

func (t *Telemetry) registerDomainMetrics() {
	t.publishToPush = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "live_monitor_publish_to_push_seconds",
		Help:    "End-to-end latency from live event start/detection to Feishu delivery.",
		Buckets: []float64{0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600},
	}, []string{"event"})
	t.pollDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "live_monitor_poll_duration_seconds",
		Help:    "Full polling cycle duration in seconds.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 40},
	})
	t.biliAPIRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "live_monitor_bili_api_requests_total",
		Help: "Bilibili API requests by endpoint and outcome.",
	}, []string{"endpoint", "outcome"})
	t.biliAPIDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "live_monitor_bili_api_duration_seconds",
		Help:    "Bilibili API request duration in seconds by endpoint.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20},
	}, []string{"endpoint"})
	t.biliRiskEvents = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "live_monitor_bili_risk_events_total",
		Help: "Bilibili anti-bot / rate-limit risk control events by endpoint and code.",
	}, []string{"endpoint", "code"})
	t.biliRiskBackoff = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "live_monitor_bili_risk_backoff_seconds",
		Help: "Current Bilibili polling backoff/cooldown wait in seconds.",
	})
	t.feishuRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "live_monitor_feishu_requests_total",
		Help: "Feishu notification delivery attempts by outcome.",
	}, []string{"outcome"})
	t.feishuDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "live_monitor_feishu_duration_seconds",
		Help:    "Feishu notification delivery duration in seconds.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 40},
	})
	t.notifications = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "live_monitor_notification_total",
		Help: "Notification delivery outcomes by final or intermediate status (ok, retry, failed, dropped).",
	}, []string{"status"})
	t.rpcDispatches = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "live_monitor_rpc_dispatch_total",
		Help: "Transcript RPC dispatch outcomes by action (start, stop) and status (ok, retry, failed, dropped).",
	}, []string{"action", "status"})
	t.pollOutcomes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "live_monitor_poll_total",
		Help: "Polling cycle outcomes (ok, risk, timeout, error, blocked).",
	}, []string{"outcome"})
	t.blindSpotSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "live_monitor_blind_spot_seconds",
		Help: "Continuous polling blind-spot duration in seconds (0 when last poll succeeded).",
	})
	t.mqConnected = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "live_monitor_mq_connected",
		Help: "Whether the NATS JetStream bridge is currently connected (1 = connected, 0 = disconnected).",
	})
	t.mqMessages = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "live_monitor_mq_messages_total",
		Help: "NATS JetStream message outcomes by direction (publish, consume, dlq) and status (ok, retry, error).",
	}, []string{"direction", "status"})
	t.processStartTime = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "live_monitor_process_start_time_seconds",
		Help: "Unix timestamp in seconds when the live monitor process started.",
	})
	t.processStartTime.Set(float64(processStartTime.UnixNano()) / 1e9)
	processRSS := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "live_monitor_process_rss_bytes",
		Help: "Resident set size of the live monitor process in bytes.",
	}, t.rss.read)
	t.Registry.MustRegister(
		t.publishToPush, t.pollDuration,
		t.biliAPIRequests, t.biliAPIDuration, t.biliRiskEvents, t.biliRiskBackoff,
		t.feishuRequests, t.feishuDuration,
		t.notifications, t.rpcDispatches, t.pollOutcomes, t.blindSpotSeconds, t.mqConnected, t.mqMessages,
		t.processStartTime, processRSS,
	)
}

func (t *Telemetry) initDefaultSeries() {
	for _, op := range []string{"detector", "notification", "http"} {
		for _, result := range []string{"success", "error"} {
			t.operations.WithLabelValues(op, result)
		}
	}
	for _, ev := range []string{"live_start", "live_end", "live_catchup"} {
		t.publishToPush.WithLabelValues(ev)
	}
	for _, outcome := range []string{"ok", "risk", "timeout", "http_error", "api_error"} {
		t.biliAPIRequests.WithLabelValues("room_get_info", outcome)
	}
	t.biliAPIDuration.WithLabelValues("room_get_info")
	for _, code := range []string{"412", "403", "429", "-352", "-401", "-412", "-509", "-799"} {
		t.biliRiskEvents.WithLabelValues("room_get_info", code)
	}
	for _, outcome := range []string{"ok", "timeout", "http_5xx", "http_4xx", "api_error", "error"} {
		t.feishuRequests.WithLabelValues(outcome)
	}
	for _, status := range []string{"ok", "retry", "failed", "dropped"} {
		t.notifications.WithLabelValues(status)
	}
	for _, action := range []string{"start", "stop"} {
		for _, status := range []string{"ok", "retry", "failed", "dropped"} {
			t.rpcDispatches.WithLabelValues(action, status)
		}
	}
	for _, outcome := range []string{"ok", "risk", "timeout", "error", "blocked"} {
		t.pollOutcomes.WithLabelValues(outcome)
	}
	t.blindSpotSeconds.Set(0)
	t.mqConnected.Set(0)
	for _, dir := range []string{"publish", "consume", "dlq"} {
		for _, st := range []string{"ok", "retry", "error"} {
			t.mqMessages.WithLabelValues(dir, st)
		}
	}
}

func (t *Telemetry) registerBuildInfo() {
	revision := "unknown"
	if b, ok := debug.ReadBuildInfo(); ok {
		for _, s := range b.Settings {
			if s.Key == "vcs.revision" {
				revision = s.Value
			}
		}
	}
	info := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "live_monitor_build_info", Help: "Build revision."}, []string{"revision"})
	info.WithLabelValues(revision).Set(1)
	t.Registry.MustRegister(info)
}

func (t *Telemetry) initTracing(ctx context.Context, c monitor.Config) error {
	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return fmt.Errorf("initialize OTLP traces: %w", err)
	}
	ratio := .1
	if c.Observability.SampleRatio != nil {
		ratio = *c.Observability.SampleRatio
	}
	name := c.Observability.ServiceName
	if name == "" {
		name = "bilibili-live-monitor"
	}
	t.provider = sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter, sdktrace.WithMaxQueueSize(256), sdktrace.WithMaxExportBatchSize(64), sdktrace.WithExportTimeout(3*time.Second)),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", name))),
	)
	t.tracer = t.provider.Tracer("live-monitor")
	return nil
}

func (t *Telemetry) Begin(ctx context.Context, op string) (context.Context, func(error)) {
	ctx, span := t.tracer.Start(ctx, op)
	start := time.Now()
	return ctx, func(err error) {
		result := "success"
		if err != nil {
			result = "error"
			span.SetStatus(codes.Error, "operation failed")
			span.SetAttributes(attribute.String("error.type", fmt.Sprintf("%T", err)))
			sc := span.SpanContext()
			slog.WarnContext(ctx, "operation_failed", "operation", op, "error_type", fmt.Sprintf("%T", err), "trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
		}
		t.operations.WithLabelValues(op, result).Inc()
		t.duration.WithLabelValues(op).Observe(time.Since(start).Seconds())
		span.End()
	}
}

func (t *Telemetry) RecordPollDuration(d time.Duration) {
	t.pollDuration.Observe(d.Seconds())
}

func (t *Telemetry) RecordPublishToPush(event string, d time.Duration) {
	t.publishToPush.WithLabelValues(event).Observe(d.Seconds())
}

func (t *Telemetry) RecordBiliAPI(endpoint, outcome string, d time.Duration) {
	t.biliAPIRequests.WithLabelValues(endpoint, outcome).Inc()
	t.biliAPIDuration.WithLabelValues(endpoint).Observe(d.Seconds())
}

func (t *Telemetry) RecordBiliRisk(endpoint, code string) {
	t.biliRiskEvents.WithLabelValues(endpoint, code).Inc()
}

func (t *Telemetry) SetBiliRiskBackoff(d time.Duration) {
	t.biliRiskBackoff.Set(d.Seconds())
}

func (t *Telemetry) RecordFeishuRequest(outcome string, d time.Duration) {
	t.feishuRequests.WithLabelValues(outcome).Inc()
	t.feishuDuration.Observe(d.Seconds())
}

func (t *Telemetry) RecordNotification(status string) {
	t.notifications.WithLabelValues(status).Inc()
}

func (t *Telemetry) RecordRPCDispatch(action, status string) {
	t.rpcDispatches.WithLabelValues(action, status).Inc()
}

func (t *Telemetry) RecordPollOutcome(outcome string) {
	t.pollOutcomes.WithLabelValues(outcome).Inc()
}

func (t *Telemetry) SetBlindSpotSeconds(d time.Duration) {
	t.blindSpotSeconds.Set(d.Seconds())
}

func (t *Telemetry) SetMQConnected(connected bool) {
	if connected {
		t.mqConnected.Set(1)
		return
	}
	t.mqConnected.Set(0)
}

func (t *Telemetry) RecordMQMessage(direction, status string) {
	t.mqMessages.WithLabelValues(direction, status).Inc()
}

func (t *Telemetry) Report(s monitor.Status) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	for k, v := range map[string]bool{"live": s.Live(now), "ready": s.Ready(now), "business": s.BusinessHealthy(now)} {
		value := 0.
		if v {
			value = 1
		}
		t.state.WithLabelValues(k).Set(value)
	}
	counts, ok := s.Pending.(map[string]int)
	if !ok {
		counts = map[string]int{}
	}
	for _, state := range []string{"pending", "sent", "failed", "expired"} {
		t.queue.WithLabelValues(state).Set(float64(counts[state]))
	}
	t.pendingJobs.Set(float64(counts["pending"]))
	t.oldestPending.Set(float64(s.OldestPending) / 1000)
	t.lastProgress.Set(float64(s.Progress) / 1000)
	t.lastObservation.Set(float64(s.LastObservation) / 1000)
	t.lastSent.Set(float64(s.LastSent) / 1000)
	leader := 0.
	if s.Leadership {
		leader = 1
	}
	t.leadership.Set(leader)
}

func (t *Telemetry) Handler() http.Handler {
	return promhttp.HandlerFor(t.Registry, promhttp.HandlerOpts{Timeout: 2 * time.Second})
}

func (t *Telemetry) Close() error {
	if t.provider == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return t.provider.Shutdown(ctx)
}

// Provider returns the process trace provider for platform spans and Kafka propagation.
func (t *Telemetry) Provider() trace.TracerProvider {
	if t.provider != nil {
		return t.provider
	}
	return noop.NewTracerProvider()
}
