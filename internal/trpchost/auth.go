package trpchost

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"os"
	"strings"
)

// StatusTokenEnv is the optional bearer token for /status and /metrics.
// Empty keeps the historical loopback-only, unauthenticated local default.
const StatusTokenEnv = "MONITOR_STATUS_TOKEN"

func statusToken() string {
	return strings.TrimSpace(os.Getenv(StatusTokenEnv))
}

// withStatusAuth requires a constant-time bearer token for status and metrics
// when MONITOR_STATUS_TOKEN is set. Liveness probes stay open so supervisors,
// Docker healthchecks and the local Nginx /healthz proxy keep working.
func withStatusAuth(next http.Handler, token string) http.Handler {
	token = strings.TrimSpace(token)
	if token == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/livez", "/readyz", "/healthz":
			next.ServeHTTP(w, r)
			return
		}
		if !tokenAuthorized(r, token) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="monitor-status"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func tokenAuthorized(r *http.Request, want string) bool {
	return tokenEqual(requestToken(r), want)
}

func requestToken(r *http.Request) string {
	if v := strings.TrimSpace(r.Header.Get("X-Monitor-Token")); v != "" {
		return v
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return auth
}

func tokenEqual(got, want string) bool {
	gotSum := sha256.Sum256([]byte(got))
	wantSum := sha256.Sum256([]byte(want))
	return subtle.ConstantTimeCompare(gotSum[:], wantSum[:]) == 1
}
