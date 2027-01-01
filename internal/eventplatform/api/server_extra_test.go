package api

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/store"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

type stubVerify struct {
	p   domain.Principal
	err error
}

func (s stubVerify) Verify(context.Context, string) (domain.Principal, error) { return s.p, s.err }

type stubControl struct{ err error }

func (s stubControl) Tenants(context.Context, domain.Principal) ([]domain.Tenant, error) {
	return []domain.Tenant{{ID: "t1", Name: "alpha"}}, s.err
}

func (s stubControl) CreateTenant(_ context.Context, _ domain.Principal, t domain.Tenant) (domain.Tenant, error) {
	t.ID = "t1"
	return t, s.err
}

func (s stubControl) Members(context.Context, domain.Principal, string) ([]domain.Member, error) {
	return []domain.Member{{Subject: "u1", Role: "owner"}}, s.err
}

func (s stubControl) PutMember(context.Context, domain.Principal, string, domain.Member, bool) error {
	return s.err
}

func (s stubControl) Targets(context.Context, domain.Principal, string) ([]domain.Target, error) {
	return []domain.Target{{ID: "tg1", TenantID: "t1", Name: "n", Kind: "feishu_group", Credentials: domain.Credentials{Secret: "top-secret"}}}, s.err
}

func (s stubControl) SaveTarget(_ context.Context, _ domain.Principal, _ string, t domain.Target, _ bool) (domain.Target, error) {
	return t, s.err
}

func (s stubControl) Subscriptions(context.Context, domain.Principal, string) ([]domain.Subscription, error) {
	return []domain.Subscription{{ID: "sub1", TenantID: "t1", RoomID: 1616}}, s.err
}

func (s stubControl) SaveSubscription(_ context.Context, _ domain.Principal, _ string, sub domain.Subscription, _ bool) (domain.Subscription, error) {
	return sub, s.err
}

func (s stubControl) RotateCredentials(context.Context, domain.Principal, string) error { return s.err }

type stubNotifications struct{ err error }

func (s stubNotifications) Jobs(context.Context, domain.Principal, string) ([]domain.Job, error) {
	return []domain.Job{{ID: "j1", State: "failed"}}, s.err
}

func (s stubNotifications) Retry(context.Context, domain.Principal, string, string) error {
	return s.err
}

type stubProjections struct{ err error }

func (s stubProjections) Statistics(context.Context, domain.Principal, string) (store.Statistics, error) {
	return store.Statistics{}, s.err
}

func (s stubProjections) RequestReplay(context.Context, domain.Principal, string, time.Time, time.Time, int) (store.Replay, error) {
	return store.Replay{ID: "r1"}, s.err
}

func (s stubProjections) Replays(context.Context, domain.Principal, string) ([]store.Replay, error) {
	return []store.Replay{{ID: "r1"}}, s.err
}

type stubObs struct{}

func (stubObs) Begin(ctx context.Context, _ string) (context.Context, func(error)) {
	return ctx, func(error) {}
}
func (stubObs) Report(monitor.Status) {}

func TestServerAllRoutesAndErrorMapping(t *testing.T) {
	srv := &Server{
		Control:       stubControl{},
		Notifications: stubNotifications{},
		Projections:   stubProjections{},
		Verify:        stubVerify{p: domain.Principal{Subject: "u1", PlatformAdmin: true}},
		Ready:         func(context.Context) error { return nil },
		Metrics:       http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
		Observer:      stubObs{},
		RetentionDays: 30,
	}
	h := srv.Handler()

	reqs := []struct {
		method string
		path   string
		body   string
		want   int
	}{
		{"GET", "/livez", "", http.StatusOK},
		{"GET", "/readyz", "", http.StatusOK},
		{"GET", "/metrics", "", http.StatusOK},
		{"GET", "/internal/auth", "", http.StatusOK},
		{"GET", "/api/v1/tenants", "", http.StatusOK},
		{"POST", "/api/v1/tenants", `{"name":"alpha"}`, http.StatusOK},
		{"GET", "/api/v1/tenants/t1/members", "", http.StatusOK},
		{"PUT", "/api/v1/tenants/t1/members/u2", `{"role":"viewer"}`, http.StatusOK},
		{"DELETE", "/api/v1/tenants/t1/members/u2", "", http.StatusOK},
		{"GET", "/api/v1/tenants/t1/targets", "", http.StatusOK},
		{"POST", "/api/v1/tenants/t1/targets", `{"name":"tg","kind":"feishu_group"}`, http.StatusOK},
		{"PUT", "/api/v1/tenants/t1/targets/tg1", `{"name":"tg","kind":"feishu_group"}`, http.StatusOK},
		{"POST", "/api/v1/tenants/t1/credentials/rotate", "", http.StatusOK},
		{"GET", "/api/v1/tenants/t1/subscriptions", "", http.StatusOK},
		{"POST", "/api/v1/tenants/t1/subscriptions", `{"room_id":1616}`, http.StatusOK},
		{"PUT", "/api/v1/tenants/t1/subscriptions/sub1", `{"room_id":1616}`, http.StatusOK},
		{"GET", "/api/v1/tenants/t1/notifications", "", http.StatusOK},
		{"POST", "/api/v1/tenants/t1/notifications/j1/retry", "", http.StatusOK},
		{"GET", "/api/v1/tenants/t1/statistics", "", http.StatusOK},
		{"GET", "/api/v1/tenants/t1/replays", "", http.StatusOK},
		{"POST", "/api/v1/tenants/t1/replays", `{"from":"2026-01-01T00:00:00Z","to":"2026-01-02T00:00:00Z"}`, http.StatusOK},
		{"POST", "/api/v1/tenants", "{bad-json", http.StatusBadRequest},
	}
	for _, tc := range reqs {
		req := httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Fatalf("%s %s: got %d want %d body=%s", tc.method, tc.path, rec.Code, tc.want, rec.Body.String())
		}
		if tc.path == "/api/v1/tenants/t1/targets" && bytes.Contains(rec.Body.Bytes(), []byte("top-secret")) {
			t.Fatal("target credentials leaked in API response")
		}
	}

	// Ready failure -> 503
	srv.Ready = func(context.Context) error { return errors.New("db down") }
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 readyz, got %d", rec.Code)
	}

	// Error status code mapping
	for err, want := range map[error]int{
		domain.ErrForbidden: http.StatusForbidden,
		domain.ErrNotFound:  http.StatusNotFound,
		domain.ErrConflict:  http.StatusConflict,
		domain.ErrQuota:     http.StatusTooManyRequests,
		domain.ErrInvalid:   http.StatusBadRequest,
		errors.New("boom"):  http.StatusServiceUnavailable,
	} {
		srv.Control = stubControl{err: err}
		r := httptest.NewRecorder()
		srv.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/api/v1/tenants", nil))
		if r.Code != want {
			t.Fatalf("err %v: got %d want %d", err, r.Code, want)
		}
	}

	// Unauthorized -> 401
	srv.Verify = stubVerify{err: errors.New("bad token")}
	r := httptest.NewRecorder()
	srv.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/internal/auth", nil))
	if r.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", r.Code)
	}
}
