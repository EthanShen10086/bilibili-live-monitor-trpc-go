package monitor

import (
	"context"
	"fmt"
	"time"
)

// Detector observes upstream state without exposing provider protocols to the worker.
type Detector interface {
	Probe(context.Context, Config) (Observation, error)
}
type Notifier interface {
	Send(context.Context, string, string) error
}
type (
	Leadership interface{ Leadership() (bool, error) }
	Timer      interface {
		Channel() <-chan time.Time
		Stop() bool
	}
)

type Clock interface {
	Now() time.Time
	NewTimer(time.Duration) Timer
}
type (
	realClock struct{}
	realTimer struct{ *time.Timer }
)

func (realClock) Now() time.Time                 { return time.Now() }
func (realClock) NewTimer(d time.Duration) Timer { return realTimer{time.NewTimer(d)} }
func (t realTimer) Channel() <-chan time.Time    { return t.C }

type Dependencies struct {
	Detector       Detector
	Notifier       Notifier
	Clock          Clock
	OpenRepository func(context.Context, string, Config) (Repository, error)
	OpenQueue      func(Config, Repository) (TaskQueue, error)
	OpenCache      func(Config) (Cache, error)
	Observer       Observer
	Transcript     LiveTranscript
	// roomAliases carries per-room labels to the notifier in multi-room mode.
	roomAliases *roomAliases
	mq          *natsLiveBridge
}

type Observer interface {
	Begin(context.Context, string) (context.Context, func(error))
	Report(Status)
}
type noopObserver struct{}

func (noopObserver) Begin(ctx context.Context, _ string) (context.Context, func(error)) {
	return ctx, func(error) {}
}
func (noopObserver) Report(Status) {}

type observedDetector struct {
	Detector
	observer Observer
}

func (d observedDetector) Probe(ctx context.Context, c Config) (o Observation, err error) {
	ctx, end := d.observer.Begin(ctx, "detector")
	defer func() { end(err) }()
	return d.Detector.Probe(ctx, c)
}

type observedNotifier struct {
	Notifier
	observer Observer
}

func (n observedNotifier) Send(ctx context.Context, text, key string) (err error) {
	ctx, end := n.observer.Begin(ctx, "notification")
	defer func() { end(err) }()
	return n.Notifier.Send(ctx, text, key)
}

func (n observedNotifier) SendNotice(ctx context.Context, v NoticeView, text, key string) (err error) {
	ctx, end := n.observer.Begin(ctx, "notification")
	defer func() { end(err) }()
	return deliverNotice(ctx, n.Notifier, v, text, key)
}

func defaultDependencies(c Config, h *HTTP) Dependencies {
	return Dependencies{Detector: h, Notifier: &Feishu{Config: c, HTTP: h}, Clock: realClock{}, OpenRepository: OpenRepository, OpenCache: OpenCache, OpenQueue: func(c Config, db Repository) (TaskQueue, error) {
		pg, ok := db.(*PostgresStore)
		if !ok {
			return nil, fmt.Errorf("redis streams requires a PostgreSQL repository")
		}
		return OpenStreamQueue(c, pg)
	}}
}

func Run(ctx context.Context, root string, c Config, h *HTTP) error {
	defer h.Client.CloseIdleConnections()
	return RunSupervised(ctx, root, c, h, defaultDependencies(c, h))
}

// NoticeNotifier is optionally implemented by notifiers that can render rich
// interactive cards. Others receive the plain-text rendering through Send.
type NoticeNotifier interface {
	SendNotice(context.Context, NoticeView, string, string) error
}

// deliverNotice sends a notice to the notifier, preferring rich cards when supported.
func deliverNotice(ctx context.Context, notify Notifier, v NoticeView, text, key string) error {
	if rich, ok := notify.(NoticeNotifier); ok {
		return rich.SendNotice(ctx, v, text, key)
	}
	return notify.Send(ctx, text, key)
}

// endAwareRepository enables live-end notices for observations stored by a worker.
type endAwareRepository struct {
	Repository
	enabled      bool
	staleAfterMs int64
}

func (r endAwareRepository) Observe(o Observation, catchup bool, ttl int) (bool, error) {
	o.NotifyEnd = r.enabled
	o.StaleAfterMs = r.staleAfterMs
	return r.Repository.Observe(o, catchup, ttl)
}

func (r endAwareRepository) IsSent(key string) (bool, error) {
	if lookup, ok := r.Repository.(DeliveryStatusLookup); ok {
		return lookup.IsSent(key)
	}
	return false, nil
}

type deliveryResult struct {
	job       *Job
	messageID string
	err       error
}

// Delivery has its own bounded lifetime. Cancellation stops acquisition, not an accepted send.
func deliver(ctx context.Context, notify Notifier, text, key string, job *Job, messageID string, done chan<- deliveryResult) {
	result := deliveryResult{job: job, messageID: messageID}
	defer func() {
		if recover() != nil {
			result.err = &RemoteError{"Notifier", "panic", false}
		}
		done <- result
	}()
	result.err = notify.Send(ctx, text, key)
}

// ActiveLiveSession forwards the optional live-session lookup to the backing repository.
func (r endAwareRepository) ActiveLiveSession() (LiveSession, error) {
	if reader, ok := r.Repository.(interface {
		ActiveLiveSession() (LiveSession, error)
	}); ok {
		return reader.ActiveLiveSession()
	}
	return LiveSession{}, nil
}
