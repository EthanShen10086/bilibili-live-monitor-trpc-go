package domain

import (
	"strings"
	"testing"
	"time"
)

func TestRolesAndPermissions(t *testing.T) {
	for _, role := range []string{"owner", "admin", "operator", "viewer"} {
		if !ValidRole(role) {
			t.Fatalf("expected valid role %s", role)
		}
	}
	if ValidRole("guest") || ValidRole("") {
		t.Fatal("unexpected valid role")
	}
	if !Can("owner", "ownership") || !Can("owner", "read") {
		t.Fatal("owner should have all permissions")
	}
	if Can("admin", "ownership") || !Can("admin", "operate") || !Can("admin", "read") {
		t.Fatal("admin permission mismatch")
	}
	if !Can("operator", "read") || !Can("operator", "operate") || Can("operator", "admin") {
		t.Fatal("operator permission mismatch")
	}
	if !Can("viewer", "read") || Can("viewer", "operate") {
		t.Fatal("viewer permission mismatch")
	}
	if Can("unknown", "read") {
		t.Fatal("unknown role must not be allowed")
	}
}

func TestPolicyValidateAndMonitorConfig(t *testing.T) {
	p := DefaultPolicy()
	if err := p.Validate(); err != nil {
		t.Fatalf("default policy invalid: %v", err)
	}
	cfg := p.MonitorConfig(1616)
	if cfg.Subscription.RoomID != 1616 || cfg.Notification.TTL != p.TTLMinutes {
		t.Fatalf("unexpected monitor config: %+v", cfg)
	}

	bad := []Policy{
		{Timezone: "Asia/Shanghai", Weekdays: []int{1}, Start: "09:00", End: "10:00", IntervalSeconds: 5, NotifiedSeconds: 60, TTLMinutes: 30},
		{Timezone: "Asia/Shanghai", Weekdays: []int{1}, Start: "09:00", End: "10:00", IntervalSeconds: 60, NotifiedSeconds: 30, TTLMinutes: 30},
		{Timezone: "Asia/Shanghai", Weekdays: []int{1}, Start: "09:00", End: "10:00", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 0},
		{Timezone: "Asia/Shanghai", Weekdays: nil, Start: "09:00", End: "10:00", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 30},
		{Timezone: "Bad/Zone", Weekdays: []int{1}, Start: "09:00", End: "10:00", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 30},
		{Timezone: "Asia/Shanghai", Weekdays: []int{0}, Start: "09:00", End: "10:00", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 30},
		{Timezone: "Asia/Shanghai", Weekdays: []int{8}, Start: "09:00", End: "10:00", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 30},
		{Timezone: "Asia/Shanghai", Weekdays: []int{1}, Start: "bad", End: "10:00", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 30},
		{Timezone: "Asia/Shanghai", Weekdays: []int{1}, Start: "09:00", End: "bad", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 30},
		{Timezone: "Asia/Shanghai", Weekdays: []int{1}, Start: "24:00", End: "24:00", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 30},
		{Timezone: "Asia/Shanghai", Weekdays: []int{1}, Start: "18:00", End: "12:00", IntervalSeconds: 60, NotifiedSeconds: 60, TTLMinutes: 30},
	}
	for i, tc := range bad {
		if err := tc.Validate(); err == nil {
			t.Fatalf("case %d: expected policy validation error", i)
		}
	}
}

func TestSubscriptionTargetAndEventValidation(t *testing.T) {
	p := DefaultPolicy()
	goodSub := Subscription{RoomID: 1616, TargetIDs: []string{"t1"}, Policy: p}
	if err := goodSub.Validate(); err != nil {
		t.Fatalf("expected valid subscription: %v", err)
	}
	for i, s := range []Subscription{
		{RoomID: 0, TargetIDs: []string{"t1"}, Policy: p},
		{RoomID: 1616, TargetIDs: nil, Policy: p},
		{RoomID: 1616, TargetIDs: []string{""}, Policy: p},
		{RoomID: 1616, TargetIDs: []string{"t1", "t1"}, Policy: p},
	} {
		if err := s.Validate(); err == nil {
			t.Fatalf("sub case %d: expected error", i)
		}
	}

	validTargets := []Target{
		{Name: "grp", Kind: "feishu_group", Credentials: Credentials{Webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/abc", Secret: "s"}},
		{Name: "priv", Kind: "feishu_private", Credentials: Credentials{AppID: "a", Secret: "s", Recipient: "u", IDType: "open_id"}},
		{Name: "mail", Kind: "smtp", Credentials: Credentials{SMTPHost: "smtp.example.com", SMTPPort: 587, From: "a@example.com", Recipient: "b@example.com"}},
	}
	for i, tgt := range validTargets {
		if err := tgt.Validate(); err != nil {
			t.Fatalf("valid target %d failed: %v", i, err)
		}
	}
	badTargets := []Target{
		{Name: "   ", Kind: "feishu_group"},
		{Name: strings.Repeat("a", 101), Kind: "feishu_group"},
		{Name: "g", Kind: "feishu_group", Credentials: Credentials{Webhook: "http://evil.com/hook/1", Secret: "s"}},
		{Name: "g", Kind: "feishu_group", Credentials: Credentials{Webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/abc", Secret: ""}},
		{Name: "p", Kind: "feishu_private", Credentials: Credentials{AppID: "a", Secret: "s", Recipient: "u", IDType: "bad"}},
		{Name: "m", Kind: "smtp", Credentials: Credentials{SMTPHost: "bad:host", SMTPPort: 587, From: "a@example.com", Recipient: "b@example.com"}},
		{Name: "m", Kind: "smtp", Credentials: Credentials{SMTPHost: "smtp.example.com", SMTPPort: 0, From: "a@example.com", Recipient: "b@example.com"}},
		{Name: "m", Kind: "smtp", Credentials: Credentials{SMTPHost: "smtp.example.com", SMTPPort: 587, From: "not-an-email", Recipient: "b@example.com"}},
		{Name: "x", Kind: "unknown"},
	}
	for i, tgt := range badTargets {
		if err := tgt.Validate(); err == nil {
			t.Fatalf("bad target %d accepted", i)
		}
	}

	goodEvt := Event{
		SpecVersion: "1.0", ID: "e1", Source: "/bilibili/rooms", Type: "live.started.v1",
		Time: time.Now(), Data: EventData{SchemaVersion: 1, RequestedRoom: 1616, SessionKey: "k1"},
	}
	if err := goodEvt.Validate(); err != nil {
		t.Fatalf("expected valid event: %v", err)
	}
	badEvt := goodEvt
	badEvt.Type = "other"
	if err := badEvt.Validate(); err == nil {
		t.Fatal("expected error for invalid event type")
	}
}
