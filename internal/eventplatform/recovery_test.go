package eventplatform

import (
	"context"
	"strings"
	"testing"
)

func TestPlatformRecoveryReturnsErrorAfterPanic(t *testing.T) {
	rsp, err := recoverPanics(context.Background(), nil, func(context.Context, interface{}) (interface{}, error) {
		panic("webhook-secret")
	})
	if err == nil || rsp != nil || strings.Contains(err.Error(), "webhook-secret") {
		t.Fatal(rsp, err)
	}
}
