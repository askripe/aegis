package natsx

import (
	"context"
	"testing"
)

// TestPublish verifies acknowledged publication, message-id propagation, and deduplication.
// See openspec/specs/event-bus/spec.md, IF-6 and IF-7.
// See openspec/specs/ingestion/spec.md, MOD-16.
func TestBusPublish(t *testing.T) {
	c, s, _ := openTest(t)
	js := inspect(t, s)
	ctx := context.Background()
	stream, err := js.Stream(ctx, "AEGIS")
	if err != nil {
		t.Fatal(err)
	}

	// Stored messages have increasing sequences and carry Nats-Msg-Id.
	ids := []string{"alertmanager:BC4:0", "alertmanager:BC4:1", "alertmanager:BC4:2"}
	var seqs []uint64
	for i, id := range ids {
		seq := publish(t, c, "aegis.alert", id, `{"n":`+string(rune('0'+i))+`}`)
		if len(seqs) > 0 && seq <= seqs[len(seqs)-1] {
			t.Fatalf("sequence %d after %d: not increasing", seq, seqs[len(seqs)-1])
		}
		seqs = append(seqs, seq)
	}
	for i, seq := range seqs {
		m, err := stream.GetMsg(ctx, seq)
		if err != nil {
			t.Fatalf("GetMsg %d: %v", seq, err)
		}
		if got := m.Header.Get("Nats-Msg-Id"); got != ids[i] {
			t.Fatalf("message %d has Nats-Msg-Id %q, want %q", seq, got, ids[i])
		}
		if m.Subject != "aegis.alert" {
			t.Fatalf("message %d on subject %q", seq, m.Subject)
		}
	}

	// Reusing the same id returns the first sequence and stores nothing new.
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before := info.State.Msgs
	again := publish(t, c, "aegis.alert", ids[0], `{"n":"again"}`)
	if again != seqs[0] {
		t.Fatalf("duplicate Publish returned %d, want the first sequence %d", again, seqs[0])
	}
	info, err = stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != before || info.State.Msgs != uint64(len(ids)) {
		t.Fatalf("stream holds %d messages after the duplicate, want %d", info.State.Msgs, len(ids))
	}

	// A subject captured by no stream is an error.
	if _, err := c.Bus().Publish(ctx, "nostream.bc4", "x:1", []byte(`{}`)); err == nil {
		t.Fatal("Publish on a subject without a stream returned no error")
	}
}
