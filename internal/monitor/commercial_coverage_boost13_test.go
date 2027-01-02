package monitor

import (
	"testing"
	"time"
)

func TestPostgresClosedDatabaseErrorBranches(t *testing.T) {
	s := newStubPostgresStore(t, nil)
	if err := s.DB.Close(); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	errs := []error{}
	_, e := s.Observe(Observation{RoomID: 1616, Live: true, Start: "s", At: now.UnixMilli()}, false, 30)
	errs = append(errs, e)
	_, e = s.Due(now)
	errs = append(errs, e)
	_, e = s.ClaimKey("k")
	errs = append(errs, e)
	_, e = s.Retry(now)
	errs = append(errs, e)
	_, e = s.CleanupHistory(30, now)
	errs = append(errs, e)
	_, e = s.Counts()
	errs = append(errs, e)
	_, e = s.Outbox()
	errs = append(errs, e)
	_, e = s.NextCleanupAt(30, now)
	errs = append(errs, e)
	_, e = s.Leadership()
	errs = append(errs, e)
	_, e = s.PollingPhase(1616)
	errs = append(errs, e)
	_, e = s.ActiveLiveSession()
	errs = append(errs, e)
	failed := 0
	for _, err := range errs {
		if err != nil {
			failed++
		}
	}
	if failed < 6 {
		t.Fatalf("expected closed postgres calls to fail, got %d/%d", failed, len(errs))
	}
}
