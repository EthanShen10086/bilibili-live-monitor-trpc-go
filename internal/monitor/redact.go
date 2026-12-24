package monitor

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"regexp"
	"strings"
)

// Log and status redaction. Patterns are deliberately broad: masking a harmless
// value is acceptable, leaking a credential is not.
var (
	redactWebhookURL = regexp.MustCompile("(?i)https?://[^\\s\"']*(?:feishu\\.cn|larksuite\\.com)/[^\\s\"']*hook/[^\\s\"'&,;]+")
	redactCookieKV   = regexp.MustCompile("(?i)\\b(SESSDATA|bili_jct|DedeUserID(?:__ckMd5)?|buvid3|csrf)\\s*=\\s*[^;\\s,\"'&]+")
	redactBearer     = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{4,}`)
	redactSecretKV   = regexp.MustCompile("(?i)([\"']?\\b(?:cookie|authorization|app[_-]?secret|api[_-]?key|access[_-]?key(?:[_-]?(?:id|secret))?|secret[_-]?key|webhook[_-]?secret|client[_-]?secret|[a-z0-9_]*token|[a-z0-9_]*secret|password|passwd)\\b[\"']?\\s*[:=]\\s*)(\"[^\"]*\"|'[^']*'|[^\\s,;&\"'}]+)")
	redactTokenShape = regexp.MustCompile(`\b(?:ghp_[A-Za-z0-9]{20,}|gho_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|sk-[A-Za-z0-9_-]{16,})`)
)

const redactedMark = "[redacted]"

// RedactSecrets masks cookies, webhook URLs, bearer/basic credentials, tokens,
// app secrets and API keys in arbitrary log or status text.
func RedactSecrets(s string) string {
	if s == "" {
		return s
	}
	s = redactWebhookURL.ReplaceAllString(s, "[redacted-webhook]")
	s = redactCookieKV.ReplaceAllString(s, "1="+redactedMark)
	s = redactBearer.ReplaceAllString(s, "1 "+redactedMark)
	s = redactSecretKV.ReplaceAllStringFunc(s, func(m string) string {
		parts := redactSecretKV.FindStringSubmatch(m)
		value := parts[2]
		if strings.HasPrefix(value, "$") || strings.Contains(value, redactedMark) {
			return m
		}
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') {
			return parts[1] + string(value[0]) + redactedMark + string(value[0])
		}
		return parts[1] + redactedMark
	})
	s = redactTokenShape.ReplaceAllString(s, redactedMark)
	return s
}

func safeLogReason(err error) string {
	if err == nil {
		return ""
	}
	return RedactSecrets(err.Error())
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

// sanitizeDetails recursively redacts strings inside structured event details.
// Values are normalized through JSON so structs, maps and slices are all covered.
func sanitizeDetails(v any) any {
	switch t := v.(type) {
	case nil:
		return nil
	case string:
		return RedactSecrets(t)
	case error:
		return safeLogReason(t)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "[unencodable details]"
	}
	var decoded any
	if json.Unmarshal(b, &decoded) != nil {
		return RedactSecrets(string(b))
	}
	return sanitizeDecoded(decoded)
}

func sanitizeDecoded(v any) any {
	switch t := v.(type) {
	case string:
		return RedactSecrets(t)
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, item := range t {
			if sensitiveKey(k) {
				if s, ok := item.(string); !ok || (!strings.HasPrefix(s, "$") && s != "") {
					out[k] = redactedMark
					continue
				}
			}
			out[k] = sanitizeDecoded(item)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, item := range t {
			out[i] = sanitizeDecoded(item)
		}
		return out
	default:
		return v
	}
}

func sensitiveKey(k string) bool {
	k = strings.ToLower(k)
	for _, needle := range []string{"secret", "token", "cookie", "password", "passwd", "authorization", "sessdata", "bili_jct", "api_key", "apikey", "webhook"} {
		if strings.Contains(k, needle) {
			return true
		}
	}
	return false
}

// redactStatus masks credential-like text in every free-form error field that
// /status, status.json and the CLI status command can expose.
func redactStatus(s *Status) {
	s.LastError = RedactSecrets(s.LastError)
	s.NotificationError = RedactSecrets(s.NotificationError)
	s.QueueError = RedactSecrets(s.QueueError)
}
