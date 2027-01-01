package monitor

import (
	"bufio"
	"context"
	"database/sql/driver"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// miniRESP is a minimal in-process RESP2 TCP server for unit testing RedisCache & StreamQueue.
type miniRESP struct {
	ln    net.Listener
	mu    sync.Mutex
	kv    map[string]string
	fail  bool
	xmsgs []string // id:key pairs returned by XREADGROUP
	claim []string // id:key pairs returned by XAUTOCLAIM
}

func startMiniRESP(t *testing.T) *miniRESP {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &miniRESP{ln: ln, kv: map[string]string{}}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *miniRESP) url() string { return "redis://" + s.ln.Addr().String() + "/0" }

func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		sz, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		out = append(out, string(buf[:sz]))
	}
	return out, nil
}

func (s *miniRESP) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	r := bufio.NewReader(c)
	for {
		args, err := readRESPArray(r)
		if err != nil || len(args) == 0 {
			return
		}
		cmd := strings.ToUpper(args[0])
		s.mu.Lock()
		fail := s.fail
		s.mu.Unlock()
		if fail && cmd != "HELLO" && cmd != "CLIENT" {
			_, _ = io.WriteString(c, "-ERR injected failure\r\n")
			continue
		}
		switch cmd {
		case "HELLO":
			_, _ = io.WriteString(c, "-ERR unknown command HELLO\r\n")
		case "CLIENT":
			_, _ = io.WriteString(c, "+OK\r\n")
		case "PING":
			_, _ = io.WriteString(c, "+PONG\r\n")
		case "GET":
			s.mu.Lock()
			v, ok := s.kv[args[1]]
			s.mu.Unlock()
			if !ok {
				_, _ = io.WriteString(c, "$-1\r\n")
			} else {
				_, _ = fmt.Fprintf(c, "$%d\r\n%s\r\n", len(v), v)
			}
		case "SET":
			s.mu.Lock()
			s.kv[args[1]] = args[2]
			s.mu.Unlock()
			_, _ = io.WriteString(c, "+OK\r\n")
		case "XGROUP":
			if len(args) > 1 && strings.ToUpper(args[1]) == "DELCONSUMER" {
				_, _ = io.WriteString(c, ":0\r\n")
			} else {
				_, _ = io.WriteString(c, "+OK\r\n")
			}
		case "XADD":
			_, _ = io.WriteString(c, "$3\r\n1-0\r\n")
		case "XREADGROUP":
			s.mu.Lock()
			var pair string
			if len(s.xmsgs) > 0 {
				pair = s.xmsgs[0]
				s.xmsgs = s.xmsgs[1:]
			}
			s.mu.Unlock()
			if pair == "" {
				_, _ = io.WriteString(c, "$-1\r\n")
			} else {
				id, k, _ := strings.Cut(pair, "|")
				// *1 -> *2(stream, *1(*2(id, *2("key", k))))
				_, _ = fmt.Fprintf(c, "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$%d\r\n%s\r\n*2\r\n$3\r\nkey\r\n$%d\r\n%s\r\n", len(id), id, len(k), k)
			}
		case "XAUTOCLAIM":
			s.mu.Lock()
			var pair string
			if len(s.claim) > 0 {
				pair = s.claim[0]
				s.claim = s.claim[1:]
			}
			s.mu.Unlock()
			if pair == "" {
				_, _ = io.WriteString(c, "*3\r\n$3\r\n0-0\r\n*0\r\n*0\r\n")
			} else {
				id, k, _ := strings.Cut(pair, "|")
				_, _ = fmt.Fprintf(c, "*3\r\n$3\r\n0-0\r\n*1\r\n*2\r\n$%d\r\n%s\r\n*2\r\n$3\r\nkey\r\n$%d\r\n%s\r\n*0\r\n", len(id), id, len(k), k)
			}
		case "XACK", "XDEL":
			_, _ = io.WriteString(c, ":1\r\n")
		default:
			_, _ = io.WriteString(c, "+OK\r\n")
		}
	}
}

func TestRedisUnitCacheAndStreamQueue(t *testing.T) {
	srv := startMiniRESP(t)
	ctx := context.Background()

	// Invalid URL & unreachable
	if _, err := OpenRedisCache("://bad", "p:"); err == nil {
		t.Fatal("expected invalid URL error")
	}
	if _, err := OpenRedisCache("redis://127.0.0.1:1/0", "p:"); err == nil {
		t.Fatal("expected unreachable error")
	}

	// OpenCache memory & redis
	var cfg Config
	cfg.Platform.SubscriptionID = "sub-1"
	cfg.Platform.Redis.URLEnv = "TEST_REDIS_URL_UNIT"
	t.Setenv("TEST_REDIS_URL_UNIT", srv.url())
	memCache, err := OpenCache(cfg)
	if err != nil {
		t.Fatalf("OpenCache memory: %v", err)
	}
	_ = memCache.Close()

	cfg.Platform.Cache = "redis"
	rCache, err := OpenCache(cfg)
	if err != nil {
		t.Fatalf("OpenCache redis: %v", err)
	}
	defer func() { _ = rCache.Close() }()

	if _, ok := rCache.Get(ctx, "missing"); ok {
		t.Fatal("expected miss")
	}
	rCache.Put(ctx, "k1", []byte("hello"), time.Minute)
	if v, ok := rCache.Get(ctx, "k1"); !ok || string(v) != "hello" {
		t.Fatalf("expected hit, got %q %v", string(v), ok)
	}
	// Oversize ignored
	rCache.Put(ctx, "big", make([]byte, 65*1024), time.Minute)
	// Failure triggers fail-open circuit breaker
	srv.mu.Lock()
	srv.fail = true
	srv.mu.Unlock()
	if _, ok := rCache.Get(ctx, "k1"); ok {
		t.Fatal("expected miss on redis error")
	}
	// While circuit open, Get/Put return immediately
	rCache.Put(ctx, "k2", []byte("v2"), time.Minute)
	if _, ok := rCache.Get(ctx, "k1"); ok {
		t.Fatal("expected miss while disabled")
	}
	srv.mu.Lock()
	srv.fail = false
	srv.mu.Unlock()

	// StreamQueue: OpenStreamQueue, Publish, Receive (XReadGroup + XAutoClaim + empty), Ack, Close
	now := time.Now()
	pg := newStubPostgresStore(t, []pgStubStep{
		// Publish: Outbox returns 1 item, then Published
		{match: "SELECT key,payload FROM lm_jobs", rows: [][]driver.Value{{"k1", "p1"}}},
		{match: "UPDATE lm_jobs SET published=true"},
		// Receive 1 (from XREADGROUP): ClaimKey returns job
		{match: "UPDATE lm_jobs SET status='expired'", affected: 0},
		{match: "WITH selected AS", rows: [][]driver.Value{{"k1", `{"roomId":100}`, int64(0), now.Add(time.Hour).UnixMilli()}}},
		{match: "UPDATE lm_scopes SET version=version+1"},
		// Receive 2 (from XAUTOCLAIM): ClaimKey returns nil -> Ack
		{match: "UPDATE lm_jobs SET status='expired'", affected: 0},
		{match: "WITH selected AS", rows: nil},
	})
	q, err := OpenStreamQueue(cfg, pg)
	if err != nil {
		t.Fatalf("OpenStreamQueue: %v", err)
	}
	defer func() { _ = q.Close() }()

	if err := q.Publish(ctx); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	srv.mu.Lock()
	srv.xmsgs = []string{"1-0|k1"}
	srv.claim = []string{"2-0|k2"}
	srv.mu.Unlock()

	job, msgID, err := q.Receive(ctx)
	if err != nil || job == nil || job.Key != "k1" || msgID != "1-0" {
		t.Fatalf("Receive 1: %+v %q %v", job, msgID, err)
	}
	if err := q.Ack(ctx, msgID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	// Receive 2 falls through to XAutoClaim, ClaimKey returns nil -> auto-ack
	job2, _, err := q.Receive(ctx)
	if err != nil || job2 != nil {
		t.Fatalf("Receive 2: %+v %v", job2, err)
	}
	// Receive 3 empty
	job3, _, err := q.Receive(ctx)
	if err != nil || job3 != nil {
		t.Fatalf("Receive 3: %+v %v", job3, err)
	}
}
