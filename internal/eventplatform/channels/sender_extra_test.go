package channels

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSenderDisallowedSMTPAndConnectFailure(t *testing.T) {
	s := Sender{AllowedSMTPHosts: []string{"allowed.example.com"}}
	err := s.Send(context.Background(), domain.Target{
		Kind:        "smtp",
		Credentials: domain.Credentials{SMTPHost: "evil.example.com", SMTPPort: 25},
	}, "hi", "k1")
	if err == nil || monitor.Retryable(err) {
		t.Fatalf("expected non-retryable host_not_allowed, got %v", err)
	}

	s2 := Sender{AllowedSMTPHosts: []string{"127.0.0.1"}}
	err = s2.Send(context.Background(), domain.Target{
		Kind:        "smtp",
		Credentials: domain.Credentials{SMTPHost: "127.0.0.1", SMTPPort: 1},
	}, "hi", "k2")
	if err == nil || !monitor.Retryable(err) {
		t.Fatalf("expected retryable connect error, got %v", err)
	}
}

func TestSenderSMTPRequiresStartTLSWhenNotPlaintext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = conn.Write([]byte("220 fake.local ESMTP\r\n"))
		buf := make([]byte, 512)
		_, _ = conn.Read(buf)
		_, _ = conn.Write([]byte("250-fake.local\r\n250 SIZE 1024\r\n"))
		_, _ = conn.Read(buf)
	}()
	addr := ln.Addr().(*net.TCPAddr)
	s := Sender{AllowedSMTPHosts: []string{"127.0.0.1"}, TestSMTPPlaintext: false}
	err = s.Send(context.Background(), domain.Target{
		Kind:        "smtp",
		Credentials: domain.Credentials{SMTPHost: "127.0.0.1", SMTPPort: addr.Port, From: "a@b.com", Recipient: "c@d.com"},
	}, "hello", "k3")
	if err == nil || monitor.Retryable(err) {
		t.Fatalf("expected non-retryable tls_required error, got %v", err)
	}
}

func TestSenderFeishuGroupViaMockHTTP(t *testing.T) {
	h := monitor.NewHTTP()
	h.Client = &http.Client{
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: 200,
				Body:       io.NopCloser(strings.NewReader("{\"code\":0,\"msg\":\"ok\"}")),
				Header:     make(http.Header),
			}, nil
		}),
	}
	s := Sender{HTTP: h}
	err := s.Send(context.Background(), domain.Target{
		Kind: "feishu_group",
		Credentials: domain.Credentials{
			Webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/fake-id",
			Secret:  "test-secret",
		},
	}, "live started", "k4")
	if err != nil {
		t.Fatalf("expected feishu group send ok, got %v", err)
	}
}
