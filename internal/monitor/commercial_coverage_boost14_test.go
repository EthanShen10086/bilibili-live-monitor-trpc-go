package monitor

import (
	"database/sql/driver"
	"errors"
	"testing"
	"time"
)

func TestPostgresStubErrorBranches(t *testing.T) {
	boom := errors.New("pg boom")
	now := time.Now()
	live := Observation{RoomID: 1616, Live: true, Start: "2027-01-01T10:00:00Z", At: now.UnixMilli()}

	observeCases := [][]pgStubStep{
		{{match: "SELECT owner FROM lm_scopes", err: boom}},
		{{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"owner-1"}}}, {match: "FROM lm_observations", err: boom}},
		{{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"owner-1"}}}, {match: "FROM lm_observations", rows: nil}, {match: "INSERT INTO lm_observations", err: boom}},
		{{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"owner-1"}}}, {match: "FROM lm_observations", rows: nil}, {match: "INSERT INTO lm_observations", affected: 1}, {match: "INSERT INTO lm_jobs", err: boom}},
		{{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"owner-1"}}}, {match: "FROM lm_observations", rows: nil}, {match: "INSERT INTO lm_observations", affected: 1}, {match: "INSERT INTO lm_jobs", affected: 1}, {match: "UPDATE lm_scopes SET version", err: boom}},
	}
	for i, steps := range observeCases {
		s := newStubPostgresStore(t, steps)
		if _, err := s.Observe(live, true, 30); err == nil {
			t.Errorf("observe case %d: expected error", i)
		}
	}

	// Same live session with a newer last_live_at takes the UPDATE branch.
	same := [][]pgStubStep{
		{
			{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"owner-1"}}},
			{match: "FROM lm_observations", rows: [][]driver.Value{{int64(1), "2027-01-01T10:00:00Z", "1616:start:2027-01-01T10:00:00Z", int64(1)}}},
			{match: "UPDATE lm_observations SET last_live_at", err: boom},
		},
	}
	for i, steps := range same {
		s := newStubPostgresStore(t, steps)
		later := live
		later.At = now.Add(time.Hour).UnixMilli()
		if _, err := s.Observe(later, false, 30); err == nil {
			t.Errorf("same-session case %d: expected error", i)
		}
	}

	claimCases := [][]pgStubStep{
		{{match: "FOR UPDATE", err: boom}},
		{{match: "FOR UPDATE", rows: [][]driver.Value{{"sub-1"}}}, {match: "SET status='expired'", err: boom}},
		{{match: "FOR UPDATE", rows: [][]driver.Value{{"sub-1"}}}, {match: "SET status='expired'", affected: 0}, {match: "WITH selected", err: boom}},
	}
	for i, steps := range claimCases {
		s := newStubPostgresStore(t, steps)
		if _, err := s.Due(now); err == nil {
			t.Errorf("claim case %d: expected error", i)
		}
	}

	retryCases := [][]pgStubStep{
		{{match: "FOR UPDATE", err: boom}},
		{{match: "FOR UPDATE", rows: [][]driver.Value{{"sub-1"}}}, {match: "status='pending',next", err: boom}},
		{{match: "FOR UPDATE", rows: [][]driver.Value{{"sub-1"}}}, {match: "status='pending',next", affected: 1}, {match: "UPDATE lm_scopes SET version", err: boom}},
	}
	for _, steps := range retryCases {
		s := newStubPostgresStore(t, steps)
		_, _ = s.Retry(now)
	}

	cleanCases := [][]pgStubStep{
		{{match: "last_cleanup", err: boom}},
		{{match: "last_cleanup", rows: [][]driver.Value{{int64(0)}}}, {match: "DELETE FROM lm_jobs", err: boom}},
		{{match: "last_cleanup", rows: [][]driver.Value{{int64(0)}}}, {match: "DELETE FROM lm_jobs", affected: 1}, {match: "SET last_cleanup", err: boom}},
	}
	for i, steps := range cleanCases {
		s := newStubPostgresStore(t, steps)
		if _, err := s.CleanupHistory(30, now); err == nil {
			t.Errorf("cleanup case %d: expected error", i)
		}
	}

	s := newStubPostgresStore(t, []pgStubStep{{match: "SELECT status,count(*)", rows: [][]driver.Value{{"pending"}}}})
	if _, err := s.Counts(); err == nil {
		t.Error("expected Counts scan error")
	}
	s = newStubPostgresStore(t, []pgStubStep{{match: "SELECT key,payload", rows: [][]driver.Value{{"only-key"}}}})
	if _, err := s.Outbox(); err == nil {
		t.Error("expected Outbox scan error")
	}

	claimed := newStubPostgresStore(t, nil)
	claimed.claims["k"] = "token"
	if err := claimed.DB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := claimed.Sent("k"); err == nil {
		t.Error("expected Complete begin error")
	}
	for _, steps := range [][]pgStubStep{
		{{match: "UPDATE lm_jobs SET status=$4", err: boom}},
		{{match: "UPDATE lm_jobs SET status=$4", affected: 0}},
		{{match: "UPDATE lm_jobs SET status=$4", affected: 1}, {match: "UPDATE lm_scopes SET version", err: boom}},
	} {
		c := newStubPostgresStore(t, steps)
		c.claims["k"] = "token"
		_ = c.Sent("k")
	}
}
