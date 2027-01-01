package trpchost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/resource"

	"gopkg.in/yaml.v3"
	trpc "trpc.group/trpc-go/trpc-go"
	thttp "trpc.group/trpc-go/trpc-go/http"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/observability"
)

const ServiceName = "trpc.live.monitor.Status"

func Handler(root string) http.Handler { return HandlerWithCache(root, nil) }
func HandlerWithCache(root string, cache monitor.Cache) http.Handler {
	return HandlerWithMetrics(root, cache, nil)
}

func HandlerWithMetrics(root string, cache monitor.Cache, metrics http.Handler) http.Handler {
	cacheKey := "status:" + monitor.ID()
	mux := http.NewServeMux()
	if metrics != nil {
		mux.Handle("/metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			metrics.ServeHTTP(w, r)
		}))
	}
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if cache != nil {
			if b, ok := cache.Get(r.Context(), cacheKey); ok {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				_, writeErr := w.Write(b)
				resource.LogError("http_response_write", writeErr)
				return
			}
		}
		s, e := monitor.ReadStatus(root)
		if e != nil {
			http.Error(w, "worker not ready", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		b, err := json.Marshal(s)
		if err != nil {
			http.Error(w, "status encoding failed", http.StatusInternalServerError)
			return
		}
		if cache != nil {
			cache.Put(r.Context(), cacheKey, b, 2*time.Second)
		}
		w.Header().Set("Cache-Control", "no-store")
		_, writeErr := w.Write(b)
		resource.LogError("http_response_write", writeErr)
	})
	probe := func(check func(monitor.Status, time.Time) bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			s, e := monitor.ReadStatus(root)
			if e != nil || !check(s, time.Now()) {
				http.Error(w, "worker unhealthy", http.StatusServiceUnavailable)
				return
			}
			_, writeErr := w.Write([]byte("ok\n"))
			resource.LogError("http_response_write", writeErr)
		}
	}
	mux.HandleFunc("/admin/dlq", handleAdminDLQList(root))
	mux.HandleFunc("/admin/dlq/replay", handleAdminDLQReplay(root))
	mux.HandleFunc("/livez", probe(monitor.Status.Live))
	mux.HandleFunc("/readyz", probe(monitor.Status.Ready))
	mux.HandleFunc("/healthz", probe(monitor.Status.BusinessHealthy))
	return withStatusAuth(mux, statusToken())
}

func LoadConfig(root string) (*trpc.Config, error) {
	b, e := os.ReadFile(filepath.Join(root, "trpc_go.yaml"))
	if e != nil {
		return nil, e
	}
	var c trpc.Config
	if yaml.Unmarshal(b, &c) != nil {
		return nil, fmt.Errorf("invalid trpc_go.yaml")
	}
	if len(c.Server.Service) != 1 || c.Server.Service[0].Name != ServiceName || c.Server.Service[0].Protocol != "http" {
		return nil, fmt.Errorf("expected one HTTP Status service")
	}
	service := c.Server.Service[0]
	if service.Address != "" || service.Nic != "" || c.Server.Admin.Nic != "" {
		return nil, fmt.Errorf("use explicit loopback IPs, not address/NIC overrides")
	}
	for _, ip := range []string{service.IP, c.Server.Admin.IP} {
		v := net.ParseIP(ip)
		if v == nil || !v.IsLoopback() {
			return nil, fmt.Errorf("tRPC status/admin must listen on loopback")
		}
	}
	if service.Port == 0 || c.Server.Admin.Port == 0 || service.Port == c.Server.Admin.Port {
		return nil, fmt.Errorf("invalid status/admin ports")
	}
	return &c, nil
}

func Run(ctx context.Context, o monitor.Options) error {
	c, e := monitor.PrepareRun(ctx, o)
	if e != nil {
		return e
	}
	cfg, e := LoadConfig(o.Root)
	if e != nil {
		return e
	}
	closePlugins, e := trpc.SetupPlugins(cfg.Plugins)
	if e != nil {
		return fmt.Errorf("initialize tRPC plugins: %w", e)
	}
	defer func() { resource.LogError("trpc_plugin_close", closePlugins()) }()
	if e = trpc.SetupClients(&cfg.Client); e != nil {
		return fmt.Errorf("initialize tRPC clients: %w", e)
	}
	server := trpc.NewServerWithConfig(cfg)
	cache, e := monitor.OpenCache(c)
	if e != nil {
		return e
	}
	defer resource.Close(cache)
	telemetry, e := observability.New(ctx, c)
	if e != nil {
		return e
	}
	defer resource.Close(telemetry)
	thttp.RegisterNoProtocolServiceMux(server.Service(ServiceName), HandlerWithMetrics(o.Root, cache, telemetry.Handler()))
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workerDone := make(chan error, 1)
	serverDone := make(chan error, 1)
	watchdogDone := make(chan error, 1)
	go func() { watchdogDone <- watchProgress(workerCtx, o.Root, 10*time.Second, 30*time.Second) }()
	server.RegisterOnShutdown(cancel)
	h := monitor.NewHTTP()
	h.SetObserver(telemetry)
	defer h.Client.CloseIdleConnections()
	go func() {
		workerDone <- monitor.RunSupervised(workerCtx, o.Root, c, h, monitor.Dependencies{Observer: telemetry})
	}()
	go func() { serverDone <- server.Serve() }()
	var runErr error
	workerFinished := false
	select {
	case runErr = <-workerDone:
		workerFinished = true
	case runErr = <-serverDone:
	case runErr = <-watchdogDone:
	case <-ctx.Done():
	}
	cancel()
	closeDone := make(chan struct{})
	go func() { resource.LogError("trpc_server_close", server.Close(nil)); close(closeDone) }()
	if !workerFinished {
		select {
		case e := <-workerDone:
			if runErr == nil {
				runErr = e
			}
		case <-time.After(65 * time.Second):
			return fmt.Errorf("worker graceful shutdown timed out")
		}
	}
	select {
	case <-closeDone:
	case <-time.After(15 * time.Second):
		return fmt.Errorf("tRPC shutdown timed out")
	}
	return runErr
}

func allowAdminDLQ(w http.ResponseWriter, r *http.Request) bool {
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	ip := net.ParseIP(host)
	if !strings.EqualFold(host, "localhost") && (ip == nil || !ip.IsLoopback()) {
		http.Error(w, "admin endpoint requires loopback host", http.StatusForbidden)
		return false
	}
	site := r.Header.Get("Sec-Fetch-Site")
	if site != "" && site != "none" && site != "same-origin" {
		http.Error(w, "cross-origin admin request rejected", http.StatusForbidden)
		return false
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || !strings.EqualFold(u.Host, r.Host) {
			http.Error(w, "cross-origin admin request rejected", http.StatusForbidden)
			return false
		}
	}
	return true
}

func adminDLQConfig(root string) (monitor.Config, error) {
	c, err := monitor.Load(root)
	if err != nil {
		if _, statErr := os.Stat(filepath.Join(root, "config.yaml")); os.IsNotExist(statErr) {
			return monitor.Config{}, nil
		}
		return monitor.Config{}, err
	}
	return c, nil
}

func parseLimitQuery(r *http.Request) int {
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			return v
		}
	}
	return 50
}

func handleAdminDLQList(root string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !allowAdminDLQ(w, r) {
			return
		}
		c, err := adminDLQConfig(root)
		if err != nil {
			http.Error(w, "configuration unavailable", http.StatusServiceUnavailable)
			return
		}
		res, err := monitor.ListDLQ(r.Context(), root, c, parseLimitQuery(r))
		if err != nil {
			http.Error(w, "dlq list failed", http.StatusInternalServerError)
			return
		}
		b, err := json.Marshal(res)
		if err != nil {
			http.Error(w, "dlq encoding failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, writeErr := w.Write(b)
		resource.LogError("http_response_write", writeErr)
	}
}

func handleAdminDLQReplay(root string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !allowAdminDLQ(w, r) {
			return
		}
		c, err := adminDLQConfig(root)
		if err != nil {
			http.Error(w, "configuration unavailable", http.StatusServiceUnavailable)
			return
		}
		key := strings.TrimSpace(r.URL.Query().Get("key"))
		limit := parseLimitQuery(r)
		if r.Body != nil {
			var req struct {
				Key   string `json:"key"`
				Limit int    `json:"limit"`
			}
			err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024)).Decode(&req)
			if err != nil && !errors.Is(err, io.EOF) {
				http.Error(w, "invalid dlq replay request", http.StatusBadRequest)
				return
			}
			if err == nil && req.Limit < 0 {
				http.Error(w, "invalid dlq replay limit", http.StatusBadRequest)
				return
			}
			if strings.TrimSpace(req.Key) != "" {
				key = strings.TrimSpace(req.Key)
			}
			if req.Limit > 0 {
				limit = req.Limit
			}
		}
		res, err := monitor.ReplayDLQ(r.Context(), root, c, key, limit)
		if err != nil {
			http.Error(w, "dlq replay failed", http.StatusInternalServerError)
			return
		}
		b, err := json.Marshal(res)
		if err != nil {
			http.Error(w, "dlq encoding failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, writeErr := w.Write(b)
		resource.LogError("http_response_write", writeErr)
	}
}
