package monitor

import (
	"context"
	"io"
	"log/slog"
	"strings"

	"github.com/EthanShen10086/bilibili-common-go/redact"
)

const redactedMark = redact.RedactedMark

// RedactSecrets masks cookies, webhook URLs, bearer/basic credentials, tokens,
// app secrets and API keys in arbitrary log or status text.
func RedactSecrets(s string) string {
	return redact.RedactSecrets(s)
}

func safeLogReason(err error) string {
	return redact.RedactError(err)
}

// SafeLogReason returns a redacted error string suitable for process logs.
func SafeLogReason(err error) string { return safeLogReason(err) }

// NewLogger writes structured JSON logs and redacts credential-like text.
func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(NewRedactHandler(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: slog.LevelInfo})))
}

// NewRedactHandler wraps a slog handler so messages, string attributes and
// errors cannot leak cookies, webhooks, bearer tokens or similar secrets.
func NewRedactHandler(inner slog.Handler) slog.Handler {
	return redactHandler{inner: inner}
}

type redactHandler struct{ inner slog.Handler }

func (h redactHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h redactHandler) Handle(ctx context.Context, r slog.Record) error {
	out := slog.NewRecord(r.Time, r.Level, RedactSecrets(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		out.AddAttrs(redactAttr(a))
		return true
	})
	return h.inner.Handle(ctx, out)
}

func (h redactHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	redacted := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		redacted[i] = redactAttr(a)
	}
	return redactHandler{inner: h.inner.WithAttrs(redacted)}
}

func (h redactHandler) WithGroup(name string) slog.Handler {
	return redactHandler{inner: h.inner.WithGroup(name)}
}

func redactAttr(a slog.Attr) slog.Attr {
	a.Value = a.Value.Resolve()
	if sensitiveKey(a.Key) {
		if a.Value.Kind() != slog.KindString || (!strings.HasPrefix(a.Value.String(), "$") && a.Value.String() != "") {
			return slog.String(a.Key, redactedMark)
		}
	}
	switch a.Value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, RedactSecrets(a.Value.String()))
	case slog.KindAny:
		switch v := a.Value.Any().(type) {
		case error:
			return slog.String(a.Key, safeLogReason(v))
		case string:
			return slog.String(a.Key, RedactSecrets(v))
		default:
			return slog.Any(a.Key, sanitizeDetails(v))
		}
	case slog.KindGroup:
		group := a.Value.Group()
		out := make([]slog.Attr, len(group))
		for i, item := range group {
			out[i] = redactAttr(item)
		}
		return slog.Attr{Key: a.Key, Value: slog.GroupValue(out...)}
	default:
		return a
	}
}

func sanitizeDetails(v any) any {
	return redact.SanitizeDetails(v)
}

func sensitiveKey(k string) bool {
	return redact.IsSensitiveKey(k)
}

// redactStatus masks credential-like text in every free-form error field that
// /status, status.json and the CLI status command can expose.
func redactStatus(s *Status) {
	s.LastError = RedactSecrets(s.LastError)
	s.NotificationError = RedactSecrets(s.NotificationError)
	s.QueueError = RedactSecrets(s.QueueError)
}
