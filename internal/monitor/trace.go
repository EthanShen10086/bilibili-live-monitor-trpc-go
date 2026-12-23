package monitor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"regexp"
	"strings"
)

type traceCtxKey struct{}

var traceIDRe = regexp.MustCompile("^[A-Za-z0-9._-]{1,64}$")

// TraceMetadataKeys are the tRPC client metadata keys understood by the
// transcript service (trace_id / x-trace-id / traceparent).
var TraceMetadataKeys = []string{"trace_id", "x-trace-id"}

// NewTraceID returns a 32-char lowercase hex trace id (W3C trace-id format).
func NewTraceID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func newSpanID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// NormalizeTraceID validates an upstream trace id; invalid values return "".
func NormalizeTraceID(v string) string {
	v = strings.ToLower(strings.TrimSpace(v))
	if v == "" || !traceIDRe.MatchString(v) {
		return ""
	}
	return v
}

// WithTraceID stores a trace id in ctx.
func WithTraceID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, traceCtxKey{}, id)
}

// TraceIDFromContext returns the trace id stored in ctx, or "".
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, ok := ctx.Value(traceCtxKey{}).(string)
	if !ok {
		return ""
	}
	return id
}

// Traceparent formats a W3C traceparent header value for the given trace id.
func Traceparent(id string) string {
	if len(id) != 32 {
		return ""
	}
	return "00-" + id + "-" + newSpanID() + "-01"
}
