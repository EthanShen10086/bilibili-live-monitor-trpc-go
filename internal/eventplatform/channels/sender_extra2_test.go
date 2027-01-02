package channels

import (
	"bufio"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
)

func startFakeSMTP(t *testing.T, handler func(net.Conn)) (string, int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				handler(c)
			}(conn)
		}
	}()
	addr := ln.Addr().(*net.TCPAddr)
	return "127.0.0.1", addr.Port
}

func TestSenderSMTPErrorBranches(t *testing.T) {
	// 1. Disallowed SMTP host
	s := Sender{AllowedSMTPHosts: []string{"allowed.example.com"}}
	err := s.Send(context.Background(), domain.Target{
		Kind:        "smtp",
		Credentials: domain.Credentials{SMTPHost: "127.0.0.1", SMTPPort: 25},
	}, "hi", "k1")
	if err == nil || !strings.Contains(err.Error(), "host_not_allowed") {
		t.Fatalf("expected host_not_allowed, got %v", err)
	}

	// 2. Connect failure (closed port)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	closedPort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	s = Sender{AllowedSMTPHosts: []string{"127.0.0.1"}, TestSMTPPlaintext: true}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = s.Send(ctx, domain.Target{
		Kind:        "smtp",
		Credentials: domain.Credentials{SMTPHost: "127.0.0.1", SMTPPort: closedPort},
	}, "hi", "k2")
	if err == nil || !strings.Contains(err.Error(), "connect") {
		t.Fatalf("expected connect error, got %v", err)
	}

	// 3. Handshake failure (server immediately closes)
	host, port := startFakeSMTP(t, func(c net.Conn) {})
	err = s.Send(ctx, domain.Target{
		Kind:        "smtp",
		Credentials: domain.Credentials{SMTPHost: host, SMTPPort: port},
	}, "hi", "k3")
	if err == nil || !strings.Contains(err.Error(), "handshake") {
		t.Fatalf("expected handshake error, got %v", err)
	}

	// 4. TLS required failure (no STARTTLS advertised, TestSMTPPlaintext=false)
	host, port = startFakeSMTP(t, func(c net.Conn) {
		_, _ = c.Write([]byte("220 fake.smtp ESMTP\r\n"))
		sc := bufio.NewScanner(c)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "EHLO") {
				_, _ = c.Write([]byte("250 fake.smtp\r\n"))
			} else {
				_, _ = c.Write([]byte("221 bye\r\n"))
				return
			}
		}
	})
	sTLS := Sender{AllowedSMTPHosts: []string{"127.0.0.1"}, TestSMTPPlaintext: false}
	err = sTLS.Send(ctx, domain.Target{
		Kind:        "smtp",
		Credentials: domain.Credentials{SMTPHost: host, SMTPPort: port},
	}, "hi", "k4")
	if err == nil || !strings.Contains(err.Error(), "tls_required") {
		t.Fatalf("expected tls_required error, got %v", err)
	}

	// 5. MAIL FROM / RCPT TO / DATA error branches
	for _, tc := range []struct {
		name     string
		failCmd  string
		wantCode string
	}{
		{"mail_fail", "MAIL", "sender"},
		{"rcpt_fail", "RCPT", "recipient"},
		{"data_fail", "DATA", "data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, p := startFakeSMTP(t, func(c net.Conn) {
				_, _ = c.Write([]byte("220 fake.smtp ESMTP\r\n"))
				sc := bufio.NewScanner(c)
				for sc.Scan() {
					line := sc.Text()
					switch {
					case strings.HasPrefix(line, "EHLO"):
						_, _ = c.Write([]byte("250 fake.smtp\r\n"))
					case strings.HasPrefix(line, tc.failCmd):
						_, _ = c.Write([]byte("550 rejected\r\n"))
					case strings.HasPrefix(line, "MAIL"), strings.HasPrefix(line, "RCPT"):
						_, _ = c.Write([]byte("250 ok\r\n"))
					default:
						_, _ = c.Write([]byte("221 bye\r\n"))
						return
					}
				}
			})
			err := s.Send(ctx, domain.Target{
				Kind: "smtp",
				Credentials: domain.Credentials{
					SMTPHost:  h,
					SMTPPort:  p,
					From:      "from@example.com",
					Recipient: "to@example.com",
				},
			}, "hi", "k5")
			if err == nil || !strings.Contains(err.Error(), tc.wantCode) {
				t.Fatalf("expected %s error, got %v", tc.wantCode, err)
			}
		})
	}
}
