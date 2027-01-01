package monitor

import (
	"errors"
	"strings"
	"time"
)

// MetricsObserver is an optional extension of Observer for domain-level
// Prometheus telemetry (Bilibili API/risk-control, Feishu delivery, and
// end-to-end notification latency).
type MetricsObserver interface {
	RecordPollDuration(d time.Duration)
	RecordPublishToPush(event string, d time.Duration)
	RecordBiliAPI(endpoint, outcome string, d time.Duration)
	RecordBiliRisk(endpoint, code string)
	SetBiliRiskBackoff(d time.Duration)
	RecordFeishuRequest(outcome string, d time.Duration)
	RecordNotification(status string)
	RecordRPCDispatch(action, status string)
	RecordPollOutcome(outcome string)
	SetBlindSpotSeconds(d time.Duration)
}

// IsBilibiliRiskCode reports whether an HTTP status or Bilibili API error code
// indicates anti-bot / rate-limit risk control.
func IsBilibiliRiskCode(code string) bool {
	switch code {
	case "412", "403", "429", "-352", "-401", "-412", "-509", "-799":
		return true
	default:
		return false
	}
}

func classifyBiliOutcome(err error) (outcome, riskCode string) {
	if err == nil {
		return "ok", ""
	}
	var r *RemoteError
	if errors.As(err, &r) {
		if IsBilibiliRiskCode(r.Code) {
			return "risk", r.Code
		}
		switch {
		case r.Code == "network_or_timeout":
			return "timeout", ""
		case r.Code == "schema_changed" || r.Code == "invalid_json":
			return "decode_error", ""
		case r.Service == "HTTP":
			return "http_error", ""
		default:
			return "api_error", ""
		}
	}
	return "error", ""
}

func classifyFeishuOutcome(err error) string {
	if err == nil {
		return "ok"
	}
	var r *RemoteError
	if errors.As(err, &r) {
		switch {
		case r.Code == "network_or_timeout":
			return "timeout"
		case r.Service == "HTTP" && strings.HasPrefix(r.Code, "5"):
			return "http_5xx"
		case r.Service == "HTTP" && strings.HasPrefix(r.Code, "4"):
			return "http_4xx"
		case r.Service == "Feishu":
			return "api_error"
		}
	}
	return "error"
}

func publishToPushLatency(n Notice, sentAt time.Time) (string, time.Duration) {
	if n.IsEnd() {
		base := n.EndedAt
		if base <= 0 {
			base = n.At
		}
		return "live_end", clampNonNegative(sentAt.Sub(time.UnixMilli(base)))
	}
	if n.Catchup {
		return "live_catchup", clampNonNegative(sentAt.Sub(time.UnixMilli(n.At)))
	}
	if n.Start != "" {
		if started, err := time.Parse(time.RFC3339, n.Start); err == nil && !sentAt.Before(started) {
			return "live_start", sentAt.Sub(started)
		}
	}
	return "live_start", clampNonNegative(sentAt.Sub(time.UnixMilli(n.At)))
}

func clampNonNegative(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}

func recordPollDuration(obs Observer, d time.Duration) {
	if m, ok := obs.(MetricsObserver); ok {
		m.RecordPollDuration(clampNonNegative(d))
	}
}

func recordPublishToPush(obs Observer, event string, d time.Duration) {
	if m, ok := obs.(MetricsObserver); ok {
		m.RecordPublishToPush(event, clampNonNegative(d))
	}
}

func recordBiliAPI(obs Observer, endpoint, outcome string, d time.Duration) {
	if m, ok := obs.(MetricsObserver); ok {
		m.RecordBiliAPI(endpoint, outcome, clampNonNegative(d))
	}
}

func recordBiliRisk(obs Observer, endpoint, code string) {
	if m, ok := obs.(MetricsObserver); ok {
		m.RecordBiliRisk(endpoint, code)
	}
}

func setBiliRiskBackoff(obs Observer, d time.Duration) {
	if m, ok := obs.(MetricsObserver); ok {
		m.SetBiliRiskBackoff(clampNonNegative(d))
	}
}

func recordFeishuRequest(obs Observer, outcome string, d time.Duration) {
	if m, ok := obs.(MetricsObserver); ok {
		m.RecordFeishuRequest(outcome, clampNonNegative(d))
	}
}

func classifyPollOutcome(err error) string {
	if err == nil {
		return "ok"
	}
	if !Retryable(err) {
		return "blocked"
	}
	outcome, _ := classifyBiliOutcome(err)
	switch outcome {
	case "risk", "timeout":
		return outcome
	default:
		return "error"
	}
}

func recordNotification(obs Observer, status string) {
	if m, ok := obs.(MetricsObserver); ok {
		m.RecordNotification(status)
	}
}

func recordRPCDispatch(obs Observer, action, status string) {
	if m, ok := obs.(MetricsObserver); ok {
		m.RecordRPCDispatch(action, status)
	}
}

func recordPollOutcome(obs Observer, outcome string) {
	if m, ok := obs.(MetricsObserver); ok {
		m.RecordPollOutcome(outcome)
	}
}

func setBlindSpotSeconds(obs Observer, d time.Duration) {
	if m, ok := obs.(MetricsObserver); ok {
		m.SetBlindSpotSeconds(clampNonNegative(d))
	}
}

// MQMetricsObserver is an optional extension of Observer for NATS JetStream metrics.
type MQMetricsObserver interface {
	SetMQConnected(connected bool)
	RecordMQMessage(direction, status string)
}

func setMQConnected(obs Observer, connected bool) {
	if m, ok := obs.(MQMetricsObserver); ok {
		m.SetMQConnected(connected)
	}
}

func recordMQMessage(obs Observer, direction, status string) {
	if m, ok := obs.(MQMetricsObserver); ok {
		m.RecordMQMessage(direction, status)
	}
}
