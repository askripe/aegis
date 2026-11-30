package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
)

// Fixed inputs: two alertname values and H(N), the lowercase hexadecimal
// SHA-256 of the link identity.
// See openspec/specs/linking/spec.md, LNK-3 and LNK-4.
const (
	lt13N1 = "lt-n1"
	lt13N2 = "lt-n2"
)

func lt13h(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// subjects returns the subjects of the stream's messages that match filter,
// each with its message count: the keys of a bucket are the subjects of its
// backing stream, read through testnats' raw JetStream API.
func subjects(t *testing.T, s *testnats.Server, stream, filter string) map[string]uint64 {
	t.Helper()
	var out struct {
		State struct {
			Subjects map[string]uint64 `json:"subjects"`
		} `json:"state"`
	}
	if err := s.JS("STREAM.INFO."+stream, map[string]any{"subjects_filter": filter}, &out); err != nil {
		t.Fatalf("stream info %s (%s): %v", stream, filter, err)
	}
	return out.State.Subjects
}

// bucketKeys returns the keys of a KV bucket that match filter, each with its
// message count: the keys of a bucket are the subjects of its backing stream
// KV_<bucket>, which the server prefixes with $KV.<bucket>. (the prefix is
// stripped here).
func bucketKeys(t *testing.T, s *testnats.Server, bucket, filter string) map[string]uint64 {
	t.Helper()
	prefix := "$KV." + bucket + "."
	out := map[string]uint64{}
	for k, n := range subjects(t, s, "KV_"+bucket, prefix+filter) {
		out[strings.TrimPrefix(k, prefix)] = n
	}
	return out
}

// alertMsgs is the number of messages of subject aegis.alert in stream AEGIS
// because linking also writes aegis.link into AEGIS.
func alertMsgs(t *testing.T, s *testnats.Server) uint64 {
	t.Helper()
	return subjects(t, s, "AEGIS", "aegis.alert")["aegis.alert"]
}

// sameKeys reports whether the two key maps hold the same keys.
func sameKeys(got, want map[string]uint64) bool {
	if len(got) != len(want) {
		return false
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			return false
		}
	}
	return true
}

// lt13Consumer is the linking consumer's info read without importing nats.go.
type lt13Consumer struct {
	Config struct {
		Durable       string        `json:"durable_name"`
		FilterSubject string        `json:"filter_subject"`
		AckPolicy     string        `json:"ack_policy"`
		MaxAckPending int           `json:"max_ack_pending"`
		AckWait       time.Duration `json:"ack_wait"`
		MaxDeliver    int           `json:"max_deliver"`
		DeliverPolicy string        `json:"deliver_policy"`
	} `json:"config"`
	NumAckPending int `json:"num_ack_pending"`
}

func linkingInfo(t *testing.T, s *testnats.Server) lt13Consumer {
	t.Helper()
	var out lt13Consumer
	if err := s.JS("CONSUMER.INFO.AEGIS.linking", nil, &out); err != nil {
		t.Fatalf("consumer info linking: %v", err)
	}
	return out
}

// TestCoreLinking verifies linking consumer composition, storage use, and input handling.
// See openspec/specs/linking/spec.md, LNK-1 and LNK-2.
// See openspec/specs/storage/spec.md, LNK-16.
func TestCoreLinking(t *testing.T) {
	s := testnats.Start(t)
	// core.Run owns the linking consumer; the test injects no extra consumer.
	// See openspec/specs/linking/spec.md, LNK-1.
	r := startCore(t, testConfig(s, "127.0.0.1:0"), Options{})

	// The lines "consumer started" name the three consumers core.Run starts —
	// linking on aegis.alert, closure on aegis.youtrack, and ticket on
	// aegis.link before the listener accepts. startCore returns from
	// the listener wrapper, which runs before the "listening" line is written,
	// so the line is waited for first.
	eventually(t, 10*time.Second, "the listening line", func() bool { return r.log.has("listening") })
	msgs := logcheck.Msgs(r.log.String())
	listeningLine := -1
	for i, m := range msgs {
		if m == "listening" {
			listeningLine = i
		}
	}
	if listeningLine < 0 {
		t.Fatalf("no listening line:\n%s", r.log)
	}
	started := logcheck.Find(r.log.String(), "consumer started")
	wantConsumers := map[string]string{"linking": "aegis.alert", "ticket": "aegis.link", "closure": "aegis.youtrack"}
	if len(started) != 3 {
		t.Fatalf("%d consumer started lines, want 3:\n%s", len(started), r.log)
	}
	// The three lines name linking, ticket, and closure exactly once each.
	startedConsumers := map[string]int{}
	for _, l := range started {
		c := l.String("consumer")
		if wantConsumers[c] != l.String("subject") {
			t.Fatalf("consumer started line %v, want one of %v", l.Fields, wantConsumers)
		}
		startedConsumers[c]++
	}
	if len(startedConsumers) != 3 || startedConsumers["linking"] != 1 || startedConsumers["ticket"] != 1 || startedConsumers["closure"] != 1 {
		t.Fatalf("consumer started lines hold %v, want one line each of linking, closure and ticket:\n%s", startedConsumers, r.log)
	}
	for i, m := range msgs {
		if m == "consumer started" && i > listeningLine {
			t.Fatalf("a consumer started after listening:\n%s", r.log)
		}
	}

	// A webhook with two firing alerts of the alertnames N1 and N2.
	body := fmt.Sprintf(`{"alerts":[{"status":"firing","labels":{"alertname":%q}},{"status":"firing","labels":{"alertname":%q}}]}`, lt13N1, lt13N2)
	status, b := post(t, r.base, body)
	if status != 200 {
		t.Fatalf("webhook: %d %q, want 200", status, b)
	}
	a := decodeAnswer(t, b)
	if len(a.Events) != 2 {
		t.Fatalf("answer %+v, want two events", a)
	}

	// A second connection reads results through its own stores.
	reader, err := natsx.Open(context.Background(), natsx.Config{
		URL:           s.URL(),
		User:          testnats.User,
		Password:      testnats.Password,
		Stream:        "AEGIS",
		KVBucket:      "aegis",
		RecordsBucket: "aegis_records",
		Logger:        slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("reader Open: %v", err)
	}
	t.Cleanup(reader.Close)

	// The bucket aegis holds the two links with the episodes equal to the two
	// event sequences of the 200 body.
	for i, name := range []string{lt13N1, lt13N2} {
		key := "link." + lt13h(name)
		episode := strconv.FormatUint(a.Events[i], 10)
		eventually(t, 10*time.Second, "the link of "+name, func() bool {
			_, err := reader.Data().Get(context.Background(), key)
			return err == nil
		})
		e, err := reader.Data().Get(context.Background(), key)
		if err != nil {
			t.Fatalf("read %s: %v", key, err)
		}
		var value map[string]string
		if err := json.Unmarshal(e.Value, &value); err != nil {
			t.Fatalf("link value %s: %v", e.Value, err)
		}
		if len(value) != 2 || value["state"] != "open" || value["episode"] != episode {
			t.Fatalf("link value of %s = %s, want exactly state open and episode %s", name, e.Value, episode)
		}
	}
	// Two aegis.link messages, and two member keys with the episodes of the
	// two events (the member write and the publish follow the link write, so
	// the counts are read once the events are there).
	eventually(t, 10*time.Second, "two link events", func() bool {
		return subjects(t, s, "AEGIS", "aegis.link")["aegis.link"] == 2
	})
	wantMembers := map[string]uint64{
		"member." + lt13h(lt13N1) + "." + strconv.FormatUint(a.Events[0], 10) + "." + a.Record + ".0": 1,
		"member." + lt13h(lt13N2) + "." + strconv.FormatUint(a.Events[1], 10) + "." + a.Record + ".1": 1,
	}
	eventually(t, 10*time.Second, "the two member keys", func() bool {
		return sameKeys(bucketKeys(t, s, "aegis", "member.>"), wantMembers)
	})

	// The consumer info of durable linking on stream AEGIS shows the required
	// settings, as core.Run registered them.
	cfg := linkingInfo(t, s).Config
	if cfg.Durable != "linking" || cfg.FilterSubject != "aegis.alert" || cfg.AckPolicy != "explicit" ||
		cfg.MaxAckPending != 1 || cfg.AckWait != 30*time.Second || cfg.MaxDeliver != 20 || cfg.DeliverPolicy != "new" {
		t.Fatalf("consumer config %+v: want durable linking, filter aegis.alert, explicit ack, max ack pending 1, ack wait 30s, max deliver 20, deliver new", cfg)
	}
	eventually(t, 10*time.Second, "both messages acknowledged", func() bool {
		return linkingInfo(t, s).NumAckPending == 0
	})

	// The records bucket keys are only record.* and each record keeps the
	// revision returned by its Create: every write of a key stores a new
	// message in the bucket's backing stream, so one message on the record
	// subject shows that linking did not overwrite it.
	if got := bucketKeys(t, s, "aegis_records", ">"); len(got) != 1 || got[a.Record] != 1 {
		t.Fatalf("records keys %v, want only %s with one write", got, a.Record)
	}
	e, err := reader.Records().Get(context.Background(), a.Record)
	if err != nil || e.Revision == 0 {
		t.Fatalf("record %s = revision %d, %v", a.Record, e.Revision, err)
	}
}

// TestCoreLinkingAuthClose verifies that terminal consumer failure stops the
// core and records the failing loop.
// See openspec/specs/process-lifecycle/spec.md, LNK-15 and IF-22.
// See openspec/specs/event-bus/spec.md, IF-24.
func TestCoreLinkingAuthClose(t *testing.T) {
	s := testnats.Start(t)
	lb := &logBuf{}
	ctx, cancel := context.WithCancelCause(context.Background())
	t.Cleanup(func() {
		cancel(nil)
		checkLog(t, lb)
	})
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, testConfig(s, "127.0.0.1:0"), Options{Logger: slog.New(slog.NewJSONHandler(lb, nil))})
	}()
	eventually(t, 20*time.Second, "listening", func() bool { return lb.has("listening") })

	// The server is restarted with another password for the core's user, as
	// The binary runtime-failure scenario does, so the connection is closed for
	// good while the linking consumer runs.
	s.RestartWith(testnats.Users("another-password-not-secret", nil))
	var err error
	select {
	case err = <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not end after the connection was closed for good")
	}

	var runErr *RunError
	if !errors.As(err, &runErr) {
		t.Fatalf("Run returned %v (%T), want *RunError", err, err)
	}
	if !strings.Contains(strings.ToLower(runErr.Error()), "authorization") {
		t.Fatalf("RunError %q does not name the authorization error", runErr.Error())
	}
	if strings.Contains(runErr.Error(), "consumer linking loop stopped") {
		t.Fatalf("the RunError %q names the loop, not the connection", runErr.Error())
	}
	// The log holds at most one "consumer loop stopped" line per consumer, and
	// every line names linking, ticket or closure: with three consumer loops
	// the closed connection may end any of them.
	lines := logcheck.Find(lb.String(), "consumer loop stopped")
	perConsumer := map[string]int{}
	for _, l := range lines {
		c := l.String("consumer")
		if c != "linking" && c != "ticket" && c != "closure" {
			t.Fatalf("consumer loop stopped line %v, want consumer linking, ticket or closure", l.Fields)
		}
		perConsumer[c]++
		if perConsumer[c] > 1 {
			t.Fatalf("%d consumer loop stopped lines of consumer %s, want at most 1:\n%s", perConsumer[c], c, lb)
		}
	}
}
