package monitor

import (
	"errors"
	"testing"
	"time"
)

type fakeSessionReader struct {
	ls  LiveSession
	err error
}

func (f fakeSessionReader) ActiveLiveSession() (LiveSession, error) { return f.ls, f.err }

type sessionRepo struct {
	Repository
	fakeSessionReader
}

type noSessionRepo struct{ Repository }

func TestTailHelpersBranches(t *testing.T) {
	now := time.Now()
	// sessionAnchor fallbacks
	if a := sessionAnchor(LiveSession{Start: "not-a-time", LastLiveAt: now.UnixMilli()}); a.UnixMilli() != now.UnixMilli() {
		t.Fatalf("expected LastLiveAt fallback, got %v", a)
	}
	if a := sessionAnchor(LiveSession{Start: "bad"}); !a.IsZero() {
		t.Fatalf("expected zero anchor, got %v", a)
	}
	if a := sessionAnchor(LiveSession{Start: now.UTC().Format(time.RFC3339)}); a.IsZero() {
		t.Fatal("expected parsed start")
	}

	// crossWindowTail: repository without ActiveLiveSession
	if ok, _, err := crossWindowTail(noSessionRepo{}, now); ok || err != nil {
		t.Fatalf("no reader: %v %v", ok, err)
	}
	if ok, _, err := crossWindowTail(sessionRepo{fakeSessionReader: fakeSessionReader{err: errors.New("db")}}, now); ok || err == nil {
		t.Fatalf("reader error: %v %v", ok, err)
	}
	if ok, _, err := crossWindowTail(sessionRepo{fakeSessionReader: fakeSessionReader{ls: LiveSession{Live: false}}}, now); ok || err != nil {
		t.Fatalf("offline: %v %v", ok, err)
	}
	if ok, _, err := crossWindowTail(sessionRepo{fakeSessionReader: fakeSessionReader{ls: LiveSession{Live: true}}}, now); ok || err != nil {
		t.Fatalf("no anchor: %v %v", ok, err)
	}
	oldAnchor := now.Add(-CrossWindowTailCap - time.Hour).UnixMilli()
	if ok, _, err := crossWindowTail(sessionRepo{fakeSessionReader: fakeSessionReader{ls: LiveSession{Live: true, LastLiveAt: oldAnchor}}}, now); ok || err != nil {
		t.Fatalf("expired tail: %v %v", ok, err)
	}
	if ok, _, err := crossWindowTail(sessionRepo{fakeSessionReader: fakeSessionReader{ls: LiveSession{Live: true, RoomID: 1616, LastLiveAt: now.Add(-time.Hour).UnixMilli()}}}, now); !ok || err != nil {
		t.Fatalf("active tail: %v %v", ok, err)
	}

	// sameTrackedSession branches
	if sameTrackedSession(Observation{RoomID: 1}, LiveSession{Live: false}) {
		t.Fatal("offline tracked session")
	}
	if sameTrackedSession(Observation{RoomID: 1}, LiveSession{Live: true, RoomID: 2}) {
		t.Fatal("different room")
	}
	if !sameTrackedSession(Observation{RoomID: 1, Start: "a"}, LiveSession{Live: true, RoomID: 1, Start: "a"}) {
		t.Fatal("same session")
	}

	// tailObservation branches
	off := Observation{RoomID: 1, Live: false}
	if got, keep, err := tailObservation(sessionRepo{fakeSessionReader: fakeSessionReader{}}, off); !keep || err != nil || got.Live {
		t.Fatalf("offline observation: %+v %v %v", got, keep, err)
	}
	live := Observation{RoomID: 1, Live: true, Start: "a"}
	if _, keep, err := tailObservation(noSessionRepo{}, live); !keep || err != nil {
		t.Fatalf("no reader: %v %v", keep, err)
	}
	if _, keep, err := tailObservation(sessionRepo{fakeSessionReader: fakeSessionReader{err: errors.New("db")}}, live); keep || err == nil {
		t.Fatalf("reader error: %v %v", keep, err)
	}
	if _, keep, err := tailObservation(sessionRepo{fakeSessionReader: fakeSessionReader{ls: LiveSession{Live: true, RoomID: 1, Start: "a"}}}, live); !keep || err != nil {
		t.Fatalf("same session: %v %v", keep, err)
	}
	if _, keep, err := tailObservation(sessionRepo{fakeSessionReader: fakeSessionReader{ls: LiveSession{Live: false}}}, live); keep || err != nil {
		t.Fatalf("ended session: %v %v", keep, err)
	}
	if got, keep, err := tailObservation(sessionRepo{fakeSessionReader: fakeSessionReader{ls: LiveSession{Live: true, RoomID: 1, Start: "b"}}}, live); !keep || err != nil || got.Live {
		t.Fatalf("new session outside window: %+v %v %v", got, keep, err)
	}
}
