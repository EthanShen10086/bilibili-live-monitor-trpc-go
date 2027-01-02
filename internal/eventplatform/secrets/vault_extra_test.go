package secrets

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
)

func TestVaultErrorBranches(t *testing.T) {
	goodKey := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	shortKey := base64.StdEncoding.EncodeToString([]byte("short"))

	if _, err := New("k1", map[string]string{"k1": "!!!not-base64"}); err == nil {
		t.Fatal("expected invalid base64 error")
	}
	if _, err := New("k1", map[string]string{"k1": shortKey}); err == nil {
		t.Fatal("expected short key error")
	}
	if _, err := New("k:1", map[string]string{"k:1": goodKey}); err == nil {
		t.Fatal("expected colon in key id error")
	}
	if _, err := New("missing", map[string]string{"k1": goodKey}); err == nil {
		t.Fatal("expected missing current key error")
	}

	v, err := New("k1", map[string]string{"k1": goodKey})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := v.Open("scope", "no-colon"); err == nil {
		t.Fatal("expected missing colon error")
	}
	if _, err := v.Open("scope", "unknown:abc"); err == nil {
		t.Fatal("expected unknown key error")
	}
	if _, err := v.Open("scope", "k1:!!!bad-base64"); err == nil {
		t.Fatal("expected bad base64 error")
	}
	if _, err := v.Open("scope", "k1:"+base64.StdEncoding.EncodeToString([]byte("tiny"))); err == nil {
		t.Fatal("expected short nonce error")
	}

	sealed, err := v.Seal("scope-a", domain.Credentials{Webhook: "https://example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Open("scope-b", sealed); err == nil {
		t.Fatal("expected integrity check error for mismatched scope")
	}

	// Encrypt invalid JSON payload with valid key & scope to hit json.Unmarshal error branch
	block, _ := aes.NewCipher(v.Keys["k1"])
	gcm, _ := cipher.NewGCM(block)
	nonce := make([]byte, gcm.NonceSize())
	ct := gcm.Seal(nonce, nonce, []byte("{not-json"), []byte("scope-a"))
	if _, err := v.Open("scope-a", "k1:"+base64.StdEncoding.EncodeToString(ct)); err == nil {
		t.Fatal("expected invalid JSON payload error")
	}
}
