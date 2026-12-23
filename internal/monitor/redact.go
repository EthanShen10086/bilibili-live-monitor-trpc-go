package monitor

import (
	"encoding/json"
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
