package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/resource"
)

type Status struct {
	OldestPending           int64  `json:"oldest_pending_at,omitempty"`
	Progress                int64  `json:"last_progress_at,omitempty"`
	Sending                 bool   `json:"sending"`
	NotificationState       string `json:"notification_state,omitempty"`
	NotificationError       string `json:"notification_error,omitempty"`
	NotificationFailures    int    `json:"notification_failures"`
	NotificationAttempts    int    `json:"notification_attempts"`
	Storage                 string `json:"storage"`
	WorkerRole              string `json:"worker_role"`
	QueueMode               string `json:"queue_mode"`
	Leadership              bool   `json:"leadership"`
	QueueError              string `json:"queue_error,omitempty"`
	ResourceSafetyVersion   int    `json:"resource_safety_version"`
	RetentionDays           int    `json:"history_retention_days"`
	AdaptiveVersion         int    `json:"adaptive_polling_version"`
	EffectiveInterval       int    `json:"effective_polling_interval_seconds"`
	NotifiedLiveInterval    int    `json:"notified_live_interval_seconds"`
	PollingPhase            string `json:"polling_phase"`
	OptimizationVersion     int    `json:"runtime_optimization_version"`
	HeartbeatSeconds        int    `json:"heartbeat_interval_seconds"`
	QueueRefreshes          int    `json:"queue_refreshes"`
	PollingInterval         int    `json:"polling_interval_seconds"`
	NextPoll                int64  `json:"next_poll_at,omitempty"`
	PID                     int    `json:"pid"`
	Host                    string `json:"host"`
	Instance                string `json:"instance"`
	Running                 bool   `json:"running"`
	Updated                 int64  `json:"updated_at"`
	Started                 int64  `json:"started_at"`
	Mode                    string `json:"mode"`
	Notification            string `json:"notification"`
	State                   string `json:"detector_state"`
	InWindow                bool   `json:"in_window"`
	CrossWindowTail         bool   `json:"cross_window_tail"`
	TemporaryOverrideActive bool   `json:"temporary_override_active"`
	TemporaryOverrideUntil  string `json:"temporary_override_until,omitempty"`
	TemporaryOverrideReason string `json:"temporary_override_reason,omitempty"`
	LastObservation         int64  `json:"last_observation_at,omitempty"`
	LastSent                int64  `json:"last_sent_at,omitempty"`
	LastError               string `json:"last_error,omitempty"`
	Pending                 any    `json:"pending"`
}

func ReadStatus(root string) (Status, error) {
	var s Status
	b, e := os.ReadFile(filepath.Join(root, "var/status.json"))
	if e != nil {
		return s, e
	}
	e = json.Unmarshal(b, &s)
	redactStatus(&s)
	return s, e
}

func resolveDependencies(c Config, h *HTTP, deps Dependencies) Dependencies {
	defaults := defaultDependencies(c, h)
	if deps.Detector == nil {
		deps.Detector = defaults.Detector
	}
	if deps.Notifier == nil {
		deps.Notifier = defaults.Notifier
	}
	if deps.Clock == nil {
		deps.Clock = defaults.Clock
	}
	if deps.OpenRepository == nil {
		deps.OpenRepository = defaults.OpenRepository
	}
	if deps.OpenQueue == nil {
		deps.OpenQueue = defaults.OpenQueue
	}
	if deps.OpenCache == nil {
		deps.OpenCache = defaults.OpenCache
	}
	if deps.Observer == nil {
		deps.Observer = noopObserver{}
	}
	if c.roomTranscriptOff {
		// This room opted out of transcription; live notifications still run.
		deps.Transcript = noopTranscript{}
	} else if deps.Transcript == nil {
		deps.Transcript = newTranscriptClient(c.Transcript)
	}
	deps.Notifier = observedNotifier{deps.Notifier, deps.Observer}
	return deps
}

func initialStatus(c Config, host string, now time.Time) Status {
	phase := "awaiting_start"
	if c.Detector.Mode == "official" {
		phase = "official"
	}
	return Status{
		PID:                   os.Getpid(),
		Host:                  host,
		Instance:              ID(),
		Running:               true,
		Started:               now.UnixMilli(),
		Mode:                  c.Detector.Mode,
		PollingInterval:       c.PollingSeconds(),
		Notification:          c.Notification.Mode,
		State:                 "starting",
		Storage:               c.Platform.StorageMode(),
		WorkerRole:            c.Platform.WorkerRole(),
		QueueMode:             c.Platform.QueueMode(),
		ResourceSafetyVersion: 1,
		RetentionDays:         c.HistoryRetentionDays(),
		AdaptiveVersion:       1,
		EffectiveInterval:     c.PollingSeconds(),
		NotifiedLiveInterval:  c.NotifiedLiveSeconds(),
		PollingPhase:          phase,
		OptimizationVersion:   1,
		HeartbeatSeconds:      int(WorkerHeartbeat / time.Second),
		NotificationState:     "healthy",
	}
}

type workerLoop struct {
	root            string
	c               Config
	h               *HTTP
	deps            Dependencies
	lifeCtx         context.Context
	db              Repository
	leader          Leadership
	distributed     bool
	streams         TaskQueue
	mq              *natsLiveBridge
	queue           QueueSchedule
	writer          *statusReporter
	transcripts     *transcriptDispatcher
	s               Status
	deliveryDone    chan deliveryResult
	inFlight        *Job
	cancelDelivery  context.CancelFunc
	next            time.Time
	nextCleanup     time.Time
	nextStream      time.Time
	currentRoomID   int64
	currentInterval int
	failures        int
	blindSpotSince  time.Time
	lastExpired     int
	wasWindow       bool
	tailing         bool
	catchup         bool
	blocked         bool
	official        *Official
}

func (w *workerLoop) now() time.Time { return w.deps.Clock.Now() }

func (w *workerLoop) report() error {
	now := w.now()
	if exp := w.queue.Counts["expired"]; exp > w.lastExpired {
		for i := 0; i < exp-w.lastExpired; i++ {
			recordNotification(w.deps.Observer, "dropped")
		}
		w.lastExpired = exp
	}
	w.s.Pending = w.queue.Counts
	w.s.OldestPending = w.queue.OldestPending
	w.s.QueueRefreshes = w.queue.Refreshes
	w.s.Progress = now.UnixMilli()
	w.s.Updated = w.s.Progress
	w.deps.Observer.Report(w.s)
	return w.writer.Report(w.s, now, false)
}

func (w *workerLoop) finishDelivery(result deliveryResult) error {
	w.inFlight = nil
	if w.cancelDelivery != nil {
		w.cancelDelivery()
	}
	w.s.Sending = false
	w.queue.Dirty = true
	if result.err == nil {
		if err := w.db.Sent(result.job.Key); err != nil {
			return err
		}
		sentTime := w.now()
		w.s.LastSent = sentTime.UnixMilli()
		w.s.NotificationError = ""
		w.s.NotificationState = "healthy"
		w.s.NotificationFailures = 0
		var sentNotice Notice
		if json.Unmarshal([]byte(result.job.Payload), &sentNotice) == nil {
			ev, lat := publishToPushLatency(sentNotice, sentTime)
			recordPublishToPush(w.deps.Observer, ev, lat)
		}
		recordNotification(w.deps.Observer, "ok")
		Event(w.root, "notice_sent", map[string]any{"key": result.job.Key, "sent_at": w.s.LastSent})
	} else {
		if err := w.db.Failed(result.job, result.err, w.now()); err != nil {
			return err
		}
		w.s.NotificationError = result.err.Error()
		w.s.NotificationState = "blocked"
		if Retryable(result.err) {
			w.s.NotificationState = "retrying"
			recordNotification(w.deps.Observer, "retry")
		} else {
			recordNotification(w.deps.Observer, "failed")
		}
		w.s.NotificationFailures++
		Event(w.root, "notification_error", w.s.NotificationError)
	}
	if result.messageID != "" && w.streams != nil {
		if err := w.streams.Ack(w.lifeCtx, result.messageID); err != nil {
			w.s.QueueError = "Redis acknowledgement unavailable; task state is durable"
		}
	}
	return nil
}

func (w *workerLoop) drainDelivery() error {
	if w.inFlight == nil {
		return nil
	}
	var result deliveryResult
	select {
	case result = <-w.deliveryDone:
	case <-time.After(42 * time.Second):
		w.cancelDelivery()
		return fmt.Errorf("notification drain timed out")
	}
	err := w.finishDelivery(result)
	if refreshErr := w.queue.Refresh(w.now()); err == nil {
		err = refreshErr
	}
	w.s.Pending = w.queue.Counts
	w.s.OldestPending = w.queue.OldestPending
	return err
}

func (w *workerLoop) updateCadence() (bool, error) {
	if w.c.Detector.Mode != "polling" || w.currentRoomID == 0 || !w.c.InWindowWithOverride(w.root, w.now()) {
		return false, nil
	}
	phase, err := w.db.PollingPhase(w.currentRoomID)
	if err != nil {
		return false, err
	}
	interval := w.c.PollingSeconds()
	if phase == "notified_live" {
		interval = w.c.NotifiedLiveSeconds()
	}
	changed := interval != w.currentInterval
	w.currentInterval = interval
	w.s.PollingPhase, w.s.EffectiveInterval = phase, interval
	return changed, nil
}

func (w *workerLoop) cleanupOfficial() error {
	if w.official == nil {
		return nil
	}
	cc, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if err := w.official.Stop(cc); err != nil {
		return err
	}
	w.official = nil
	return nil
}

func (w *workerLoop) evaluateWindow(now time.Time) (bool, bool, error) {
	window := w.c.InWindowWithOverride(w.root, now) && w.c.Platform.WorkerRole() != "sender"
	if w.distributed && w.c.Platform.WorkerRole() != "sender" {
		var err error
		w.s.Leadership, err = w.leader.Leadership()
		if err != nil {
			return false, false, fmt.Errorf("scheduling leadership unavailable")
		}
		window = window && w.s.Leadership
	}
	w.s.InWindow = window
	tail := false
	if !window && w.c.Platform.WorkerRole() != "sender" && (!w.distributed || w.s.Leadership) {
		var err error
		if tail, _, err = crossWindowTail(w.db, now); err != nil {
			return false, false, err
		}
	}
	w.s.CrossWindowTail = tail
	ov := temporaryOverrideState(w.root, now)
	w.s.TemporaryOverrideActive, w.s.TemporaryOverrideUntil, w.s.TemporaryOverrideReason = ov.Active, "", ""
	if ov.Present {
		w.s.TemporaryOverrideUntil = ov.Until
	}
	if ov.Active {
		w.s.TemporaryOverrideReason = ov.Reason
	}
	return window, tail, nil
}

func (w *workerLoop) handleOutsideWindow(ctx context.Context) (bool, error) {
	if err := w.cleanupOfficial(); err != nil {
		w.s.State = "session_cleanup_failed"
		w.s.LastError = err.Error()
		if err = w.report(); err != nil {
			return false, err
		}
		if Pause(ctx, WorkerHeartbeat) != nil {
			return true, nil
		}
		return true, nil
	}
	w.s.State = "outside_window"
	if w.distributed && !w.s.Leadership && w.c.Platform.WorkerRole() != "sender" {
		w.s.State = "standby"
	}
	if w.c.Platform.WorkerRole() == "sender" {
		w.s.State = "healthy"
	}
	w.s.PollingPhase = "outside_window"
	w.wasWindow = false
	w.tailing = false
	w.catchup = true
	w.next = time.Time{}
	setBiliRiskBackoff(w.deps.Observer, 0)
	return false, nil
}

func (w *workerLoop) enterWindow(tail bool) {
	if tail {
		if !w.tailing {
			w.next = time.Time{}
		}
		w.tailing = true
		if w.c.Detector.Mode == "polling" {
			w.currentInterval = w.c.NotifiedLiveSeconds()
			w.s.PollingPhase = "cross_window_tail"
			w.s.EffectiveInterval = w.currentInterval
			w.s.State = "healthy"
		}
	} else if !w.wasWindow {
		w.catchup = true
		w.next = time.Time{}
		if w.c.Detector.Mode == "polling" {
			w.currentInterval = w.c.PollingSeconds()
			w.s.PollingPhase = "awaiting_start"
			w.s.EffectiveInterval = w.currentInterval
		}
	}
	w.wasWindow = !tail
}

func (w *workerLoop) pollOnce(ctx context.Context, now time.Time, tail bool) error {
	if w.blocked || now.Before(w.next) {
		return nil
	}
	pollStart := time.Now()
	o, err := w.deps.Detector.Probe(ctx, w.c)
	if err != nil {
		recordPollDuration(w.deps.Observer, time.Since(pollStart))
		if w.blindSpotSince.IsZero() {
			w.blindSpotSince = now
		}
		recordPollOutcome(w.deps.Observer, classifyPollOutcome(err))
		setBlindSpotSeconds(w.deps.Observer, now.Sub(w.blindSpotSince))
		w.failures++
		w.blocked = !Retryable(err)
		w.s.State = "retrying"
		if w.blocked {
			w.s.State = "blocked"
		}
		w.s.LastError = err.Error()
		delay := RetryDelay(err, w.failures, w.currentInterval)
		setBiliRiskBackoff(w.deps.Observer, delay)
		w.next = w.now().Add(delay)
		Event(w.root, "detector_error", w.s.LastError)
		return nil
	}
	if ctx.Err() == nil && (tail || w.c.InWindowWithOverride(w.root, w.now())) {
		if err := w.recordObservation(o, tail); err != nil {
			recordPollDuration(w.deps.Observer, time.Since(pollStart))
			return err
		}
	}
	recordPollDuration(w.deps.Observer, time.Since(pollStart))
	recordPollOutcome(w.deps.Observer, "ok")
	w.blindSpotSince = time.Time{}
	setBlindSpotSeconds(w.deps.Observer, 0)
	setBiliRiskBackoff(w.deps.Observer, 0)
	w.failures = 0
	w.s.State = "healthy"
	w.s.LastError = ""
	w.next = w.now().Add(PollDelay(w.currentInterval))
	if tail {
		w.next = w.now().Add(PollDelay(w.c.NotifiedLiveSeconds()))
	}
	return nil
}

func (w *workerLoop) recordObservation(o Observation, tail bool) error {
	var added bool
	var err error
	record := true
	if tail && !w.c.InWindowWithOverride(w.root, w.now()) {
		o, record, err = tailObservation(w.db, o)
		if err != nil {
			return err
		}
	}
	if record {
		added, err = w.db.Observe(o, w.catchup, w.c.Notification.TTL)
		if err != nil {
			return err
		}
		w.transcripts.Observe(o)
	}
	w.catchup = false
	w.s.LastObservation = o.At
	w.queue.Dirty = w.queue.Dirty || added
	w.currentRoomID = o.RoomID
	_, err = w.updateCadence()
	return err
}

func (w *workerLoop) stepOfficial(ctx context.Context, now time.Time, tail bool) (bool, error) {
	if w.s.State == "session_cleanup_failed" && w.official != nil {
		if ce := w.cleanupOfficial(); ce != nil {
			w.s.LastError = ce.Error()
			if err := w.report(); err != nil {
				return false, err
			}
			if pauseErr := Pause(ctx, WorkerHeartbeat); pauseErr != nil {
				return true, nil
			}
			return true, nil
		}
		w.s.State = "retrying"
		if w.blocked {
			w.s.State = "blocked"
		}
		w.next = w.now().Add(Backoff(w.failures+1, 10))
	}
	if !w.blocked && w.official == nil && !now.Before(w.next) {
		skip, err := w.startOfficial(ctx, tail)
		if skip || err != nil {
			return skip, err
		}
	}
	if w.official != nil {
		w.drainOfficial(ctx, tail)
	}
	return false, nil
}

func (w *workerLoop) startOfficial(ctx context.Context, tail bool) (bool, error) {
	o, err := w.deps.Detector.Probe(ctx, w.c)
	if err == nil {
		w.official = NewOfficial(w.c, w.h, o.RoomID)
		err = w.official.Start(ctx)
	}
	if err == nil && (tail || w.c.InWindowWithOverride(w.root, w.now())) {
		_, err = w.db.Observe(o, true, w.c.Notification.TTL)
		if err == nil {
			w.transcripts.Observe(o)
		}
		w.s.LastObservation = o.At
		w.queue.Dirty = true
	}
	if err == nil {
		w.failures = 0
		w.s.State = "healthy"
		w.s.LastError = ""
		return false, nil
	}
	w.blocked = !Retryable(err)
	if ce := w.cleanupOfficial(); ce != nil {
		w.s.State = "session_cleanup_failed"
		w.s.LastError = ce.Error()
		if reportErr := w.report(); reportErr != nil {
			return false, reportErr
		}
		if pauseErr := Pause(ctx, WorkerHeartbeat); pauseErr != nil {
			return true, nil
		}
		return true, nil
	}
	w.failures++
	w.s.State = "retrying"
	if w.blocked {
		w.s.State = "blocked"
	}
	w.s.LastError = err.Error()
	w.next = w.now().Add(Backoff(w.failures, 10))
	return false, nil
}

func (w *workerLoop) drainOfficial(ctx context.Context, tail bool) {
	err := w.official.Tick(ctx)
	for err == nil {
		select {
		case o := <-w.official.Events:
			if tail || w.c.InWindowWithOverride(w.root, w.now()) {
				_, err = w.db.Observe(o, false, w.c.Notification.TTL)
				if err == nil {
					w.transcripts.Observe(o)
				}
				w.s.LastObservation = o.At
				w.queue.Dirty = true
			}
		default:
			goto drained
		}
	}
drained:
	if err == nil {
		return
	}
	w.blocked = !Retryable(err)
	if ce := w.cleanupOfficial(); ce != nil {
		w.s.State = "session_cleanup_failed"
		w.s.LastError = ce.Error()
		return
	}
	w.failures++
	w.s.State = "retrying"
	if w.blocked {
		w.s.State = "blocked"
	}
	w.s.LastError = err.Error()
	w.next = w.now().Add(Backoff(w.failures, 10))
}

func (w *workerLoop) cleanupHistory() error {
	if w.nextCleanup.IsZero() || w.now().Before(w.nextCleanup) {
		return nil
	}
	removed, err := w.db.CleanupHistory(w.c.HistoryRetentionDays(), w.now())
	if err != nil {
		return err
	}
	w.queue.Dirty = w.queue.Dirty || removed > 0
	w.nextCleanup, err = w.db.NextCleanupAt(w.c.HistoryRetentionDays(), w.now())
	if err != nil {
		return err
	}
	if removed > 0 {
		Event(w.root, "history_cleaned", removed)
	}
	return nil
}

func (w *workerLoop) dispatchJob(ctx context.Context) error {
	var job *Job
	messageID := ""
	if w.streams != nil && !w.now().Before(w.nextStream) {
		w.nextStream = w.now().Add(5 * time.Second)
		err := w.streams.Publish(ctx)
		if err == nil && w.c.Platform.WorkerRole() != "detector" && w.inFlight == nil && ctx.Err() == nil {
			job, messageID, err = w.streams.Receive(ctx)
		}
		if err != nil {
			w.s.QueueError = "Redis queue unavailable; durable database recovery active"
		} else {
			w.s.QueueError = ""
		}
		if job != nil {
			w.queue.Dirty = true
		}
	}
	if job == nil && w.inFlight == nil && ctx.Err() == nil && w.c.Platform.WorkerRole() != "detector" && !w.queue.NextDue.IsZero() && !w.now().Before(w.queue.NextDue) {
		var err error
		job, err = w.db.Due(w.now())
		if err != nil {
			return err
		}
		w.queue.Dirty = true
	}
	if job == nil {
		return nil
	}
	var n Notice
	if json.Unmarshal([]byte(job.Payload), &n) != nil {
		return fmt.Errorf("invalid durable notification payload")
	}
	sendKey := job.Key
	if w.distributed {
		sendKey = w.c.Platform.SubscriptionID + ":" + job.Key
	}
	if w.mq != nil && w.mq.Connected() {
		kind := "live_start"
		if n.IsEnd() {
			kind = "live_end"
		} else if n.Catchup {
			kind = "live_catchup"
		}
		env := mqLiveEnvelope{
			EventKey:  sendKey,
			JobKey:    job.Key,
			Kind:      kind,
			RoomID:    w.c.Subscription.RoomID,
			Notice:    n,
			CreatedAt: w.now().UnixMilli(),
		}
		if err := w.mq.Publish(ctx, env); err == nil {
			w.inFlight = job
			w.s.Sending = true
			w.s.NotificationAttempts++
			return nil
		}
	}
	sendCtx, cancel := context.WithTimeout(w.lifeCtx, 40*time.Second)
	w.cancelDelivery = cancel
	w.inFlight = job
	w.s.Sending = true
	w.s.NotificationAttempts++
	go deliverNoticeAsync(sendCtx, w.deps.Notifier, noticeView(n, w.c, w.deps.roomAliases), noticeText(n, w.c, w.deps.roomAliases), sendKey, job, messageID, w.deliveryDone)
	return nil
}

func (w *workerLoop) waitNext(ctx context.Context, window, tail bool) error {
	after := w.now()
	boundary := after.Truncate(time.Minute).Add(time.Minute)
	queueDeadline := w.queue.NextDue
	if w.inFlight != nil || w.c.Platform.WorkerRole() == "detector" {
		queueDeadline = time.Time{}
	}
	deadline := Earliest(after.Add(WorkerHeartbeat), w.queue.NextCheck, queueDeadline, w.nextCleanup, boundary, w.nextStream)
	if (window || tail) && !w.blocked && (w.c.Detector.Mode == "polling" || w.official == nil) {
		deadline = Earliest(deadline, w.next)
	}
	var events <-chan Observation
	var changed <-chan struct{}
	if w.official != nil && w.s.State != "session_cleanup_failed" {
		w.official.mu.Lock()
		ack := w.official.lastAck
		w.official.mu.Unlock()
		deadline = Earliest(deadline, w.official.lastGame.Add(20*time.Second), ack.Add(45*time.Second+time.Millisecond))
		events = w.official.Events
		changed = w.official.Changed
	}
	timer := w.deps.Clock.NewTimer(max(time.Millisecond, deadline.Sub(w.now())))
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case result := <-w.deliveryDone:
		return w.finishDelivery(result)
	case <-timer.Channel():
	case <-changed:
	case o := <-events:
		if (tail || w.c.InWindowWithOverride(w.root, w.now())) && ctx.Err() == nil {
			if _, err := w.db.Observe(o, false, w.c.Notification.TTL); err != nil {
				return err
			}
			w.transcripts.Observe(o)
			w.s.LastObservation = o.At
			w.queue.Dirty = true
		}
	}
	return nil
}

func (w *workerLoop) step(ctx context.Context) error {
	select {
	case result := <-w.deliveryDone:
		if err := w.finishDelivery(result); err != nil {
			return err
		}
	default:
	}
	if changed, err := w.updateCadence(); err != nil {
		return err
	} else if changed {
		w.next = w.now().Add(PollDelay(w.currentInterval))
	}
	now := w.now()
	window, tail, err := w.evaluateWindow(now)
	if err != nil {
		return err
	}
	if !window && !tail {
		skip, err := w.handleOutsideWindow(ctx)
		if skip || err != nil {
			return err
		}
	} else {
		w.enterWindow(tail)
		if w.c.Detector.Mode == "polling" {
			if err := w.pollOnce(ctx, now, tail); err != nil {
				return err
			}
		} else {
			skip, err := w.stepOfficial(ctx, now, tail)
			if skip || err != nil {
				return err
			}
		}
	}
	if err := w.cleanupHistory(); err != nil {
		return err
	}
	if err := w.queue.Refresh(w.now()); err != nil {
		return err
	}
	if err := w.dispatchJob(ctx); err != nil {
		return err
	}
	w.s.NextPoll = 0
	if !w.next.IsZero() {
		w.s.NextPoll = w.next.UnixMilli()
	}
	if err := w.queue.Refresh(w.now()); err != nil {
		return err
	}
	if err := w.report(); err != nil {
		return err
	}
	return w.waitNext(ctx, window, tail)
}

type workerResources struct {
	deps        Dependencies
	db          Repository
	streams     TaskQueue
	mq          *natsLiveBridge
	host        string
	nextCleanup time.Time
	cleanup     func()
}

func openWorkerResources(lifeCtx context.Context, root string, c Config, h *HTTP, deps Dependencies) (*workerResources, error) {
	deps = resolveDependencies(c, h, deps)
	if err := c.Platform.Validate(c); err != nil {
		return nil, err
	}
	if err := c.Credentials(); err != nil {
		return nil, err
	}
	cleanups := []func(){}
	rollback := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}
	release, err := Lock(root, "instance")
	if err != nil {
		return nil, err
	}
	cleanups = append(cleanups, release)

	db, err := deps.OpenRepository(lifeCtx, root, c)
	if err != nil {
		rollback()
		return nil, err
	}
	cleanups = append(cleanups, func() { resource.Close(db) })
	db = endAwareRepository{Repository: db, enabled: c.LiveEndEnabled(), staleAfterMs: staleOfflineGap(c).Milliseconds()}

	if c.Platform.CacheMode() == "redis" && c.Platform.WorkerRole() != "sender" {
		cache, cacheErr := deps.OpenCache(c)
		if cacheErr != nil {
			rollback()
			return nil, cacheErr
		}
		cleanups = append(cleanups, func() { resource.Close(cache) })
		deps.Detector = cachedDetector{Detector: deps.Detector, cache: cache, now: deps.Clock.Now}
	}
	deps.Detector = observedDetector{deps.Detector, deps.Observer}

	host, err := os.Hostname()
	if err != nil {
		rollback()
		return nil, err
	}
	var streams TaskQueue
	if c.Platform.QueueMode() == "redis_streams" {
		streams, err = deps.OpenQueue(c, db)
		if err != nil {
			rollback()
			return nil, err
		}
		cleanups = append(cleanups, func() { resource.Close(streams) })
	}
	nextCleanup, err := db.NextCleanupAt(c.HistoryRetentionDays(), deps.Clock.Now())
	if err != nil {
		rollback()
		return nil, err
	}
	mqBridge := deps.mq
	if c.MQ.Enabled && mqBridge == nil {
		mqBridge = newNATSLiveBridge(c.MQ, deps.Observer)
		mqBridge.Start(lifeCtx)
		cleanups = append(cleanups, mqBridge.Close)
	}
	return &workerResources{
		deps:        deps,
		db:          db,
		streams:     streams,
		mq:          mqBridge,
		host:        host,
		nextCleanup: nextCleanup,
		cleanup:     rollback,
	}, nil
}

func newWorkerLoop(lifeCtx context.Context, root string, c Config, h *HTTP, res *workerResources) *workerLoop {
	leader, distributed := res.db.(Leadership)
	return &workerLoop{
		root:            root,
		c:               c,
		h:               h,
		deps:            res.deps,
		lifeCtx:         lifeCtx,
		db:              res.db,
		leader:          leader,
		distributed:     distributed,
		streams:         res.streams,
		mq:              res.mq,
		queue:           QueueSchedule{Store: res.db, Dirty: true},
		writer:          newStatusReporter(filepath.Join(root, "var/status.json")),
		s:               initialStatus(c, res.host, res.deps.Clock.Now()),
		deliveryDone:    make(chan deliveryResult, 1),
		nextCleanup:     res.nextCleanup,
		currentInterval: c.PollingSeconds(),
		catchup:         true,
	}
}

func (w *workerLoop) registerMQDelivery() func() {
	if w.mq == nil {
		return func() {}
	}
	roomID := w.c.Subscription.RoomID
	w.mq.RegisterHandler(roomID, func(mCtx context.Context, env mqLiveEnvelope) error {
		if lookup, ok := w.db.(DeliveryStatusLookup); ok && env.JobKey != "" {
			if sent, lookupErr := lookup.IsSent(env.JobKey); lookupErr == nil && sent {
				slog.Info("mq_delivery_skipped_already_sent", "room_id", roomID, "job_key", env.JobKey)
				return nil
			}
		}
		sendCtx, cancel := context.WithTimeout(mCtx, 40*time.Second)
		defer cancel()
		err := deliverNotice(sendCtx, w.deps.Notifier, noticeView(env.Notice, w.c, w.deps.roomAliases), noticeText(env.Notice, w.c, w.deps.roomAliases), env.EventKey)
		if err == nil && !w.distributed && env.JobKey != "" {
			if markErr := w.db.Sent(env.JobKey); markErr != nil {
				slog.Warn("mq_mark_sent_failed", "room_id", roomID, "job_key", env.JobKey, "error", markErr.Error())
			}
		}
		job := &Job{Key: env.JobKey}
		if raw, mErr := json.Marshal(env.Notice); mErr == nil {
			job.Payload = string(raw)
		}
		select {
		case w.deliveryDone <- deliveryResult{job: job, err: err}:
		default:
		}
		return err
	})
	return func() { w.mq.UnregisterHandler(roomID) }
}

func RunWithDependencies(ctx context.Context, root string, c Config, h *HTTP, deps Dependencies) (runErr error) {
	lifeCtx, cancelLife := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelLife()
	defer func() {
		if recover() != nil {
			runErr = fmt.Errorf("worker panicked")
		}
	}()
	res, err := openWorkerResources(lifeCtx, root, c, h, deps)
	if err != nil {
		return err
	}
	defer res.cleanup()
	w := newWorkerLoop(lifeCtx, root, c, h, res)
	if err := w.queue.Refresh(w.now()); err != nil {
		return err
	}
	defer func() {
		w.s.Running = false
		w.s.State = "stopped"
		w.deps.Observer.Report(w.s)
		if err := w.writer.Close(w.s, w.now()); runErr == nil {
			runErr = err
		}
	}()
	defer func() {
		if err := w.drainDelivery(); runErr == nil {
			runErr = err
		}
	}()
	if err := w.report(); err != nil {
		return err
	}
	defer w.registerMQDelivery()()
	w.transcripts = startTranscriptDispatcher(lifeCtx, c, res.deps.Transcript)
	w.transcripts.observer = res.deps.Observer
	defer w.transcripts.Close()
	defer func() { runErr = errors.Join(runErr, w.cleanupOfficial()) }()
	for ctx.Err() == nil {
		if err := w.step(ctx); err != nil {
			return err
		}
	}
	return nil
}

func deliverNoticeAsync(ctx context.Context, notify Notifier, v NoticeView, text, key string, job *Job, messageID string, done chan<- deliveryResult) {
	result := deliveryResult{job: job, messageID: messageID}
	defer func() {
		if recover() != nil {
			result.err = &RemoteError{"Notifier", "panic", false}
		}
		done <- result
	}()
	result.err = deliverNotice(ctx, notify, v, text, key)
}

func noticeAlias(n Notice, c Config, aliases *roomAliases) string {
	if a := aliases.get(n.RoomID); a != "" {
		return a
	}
	if a := aliases.get(c.Subscription.RoomID); a != "" {
		return a
	}
	return c.roomAlias
}

func noticeView(n Notice, c Config, aliases *roomAliases) NoticeView {
	return BuildNoticeView(n, c.Subscription.RoomID, noticeAlias(n, c, aliases))
}

// noticeText keeps the legacy live-start text byte-for-byte when no alias is configured.
func noticeText(n Notice, c Config, aliases *roomAliases) string {
	alias := noticeAlias(n, c, aliases)
	if n.IsEnd() {
		return BuildNoticeView(n, c.Subscription.RoomID, alias).Text()
	}
	text := FormatNotice(n, c.Subscription.RoomID)
	if alias != "" {
		text = strings.Replace(text, "[B站订阅] ", "[B站订阅] "+alias+" ", 1)
	}
	return text
}
