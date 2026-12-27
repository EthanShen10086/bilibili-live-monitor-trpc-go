package monitor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHTTPDefaultUserAgent(t *testing.T) {
	var gotUA string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	h := NewHTTP()
	var out map[string]bool
	if err := h.JSON(context.Background(), "GET", srv.URL, nil, nil, &out); err != nil {
		t.Fatalf("default UA request failed: %v", err)
	}
	if !strings.Contains(gotUA, "Mozilla/5.0") || !strings.Contains(gotUA, "Chrome/") {
		t.Fatalf("expected realistic Chrome User-Agent, got %q", gotUA)
	}

	custom := "CustomProbe/1.0"
	if err := h.JSON(context.Background(), "GET", srv.URL, nil, map[string]string{"User-Agent": custom}, &out); err != nil {
		t.Fatalf("custom UA request failed: %v", err)
	}
	if gotUA != custom {
		t.Fatalf("expected custom UA %q to override default, got %q", custom, gotUA)
	}
}

func TestPollDelayBoundedJitter(t *testing.T) {
	if d := PollDelay(0); d != 0 {
		t.Fatalf("PollDelay(0) = %v, want 0", d)
	}
	cases := []struct {
		sec     int
		minWait time.Duration
		maxWait time.Duration
	}{
		{10, 10 * time.Second, 10*time.Second + 500*time.Millisecond},
		{60, 60 * time.Second, 63 * time.Second},
		{300, 300 * time.Second, 303 * time.Second},
	}
	for _, tc := range cases {
		seen := map[time.Duration]struct{}{}
		for range 100 {
			d := PollDelay(tc.sec)
			if d < tc.minWait || d > tc.maxWait {
				t.Fatalf("PollDelay(%d) = %v, want in [%v, %v]", tc.sec, d, tc.minWait, tc.maxWait)
			}
			seen[d] = struct{}{}
		}
		if len(seen) < 2 {
			t.Fatalf("PollDelay(%d) produced no jitter variation across 100 samples", tc.sec)
		}
	}
}
