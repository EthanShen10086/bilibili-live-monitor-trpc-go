package monitor

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestDLQSecondaryRoomAndDuplicateReplay(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	now := time.Now()
	path := filepath.Join(secondaryRoot(root, 23564349), "var/state.sqlite")
	db, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.DB.Exec("INSERT INTO jobs(key,payload,status,attempts,next,expires,last_error) VALUES(?,?, 'failed',1,?,?,?)", "secondary-job", "{}", now.UnixMilli(), now.Add(time.Hour).UnixMilli(), "failed")
	if err != nil {
		t.Fatal(err)
	}
	_, url := startEmbeddedNATSWithToken(t, "")
	c := testConfig(t)
	c.MQ = MQConfig{Enabled: true, NatsURL: url}.normalized()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{Name: c.MQ.Stream, Subjects: []string{c.MQ.Subject, c.MQ.DLQSubject}}); err != nil {
		t.Fatal(err)
	}
	env := mqLiveDLQEnvelope{mqLiveEnvelope: mqLiveEnvelope{EventKey: "secondary-job", JobKey: "secondary-job", RoomID: 23564349}}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(c.MQ.DLQSubject, raw); err != nil {
		t.Fatal(err)
	}
	listed, err := ListDLQ(ctx, root, c, 10)
	if err != nil || len(listed.SQLite) != 1 || len(listed.NATS) != 1 {
		t.Fatalf("secondary room DLQ missing: %+v, %v", listed, err)
	}
	replayed, err := ReplayDLQ(ctx, root, c, "secondary-job", 10)
	if err != nil || replayed.TotalReplayed != 1 || replayed.SQLiteReplayed != 1 || replayed.NATSReplayed != 0 {
		t.Fatalf("expected one replay: %+v, %v", replayed, err)
	}
	if err := db.Sent("secondary-job"); err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(c.MQ.DLQSubject, raw); err != nil {
		t.Fatal(err)
	}
	replayed, err = ReplayDLQ(ctx, root, c, "", 10)
	if err != nil || replayed.TotalReplayed != 0 {
		t.Fatalf("already sent notification replayed: %+v, %v", replayed, err)
	}
	info, err := js.StreamInfo(c.MQ.Stream)
	if err != nil || info.State.Msgs != 0 {
		t.Fatalf("expected no republished or remaining DLQ messages: %+v, %v", info, err)
	}
}
