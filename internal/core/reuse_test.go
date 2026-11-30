package core

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
)

// publish stores payload on subject through the raw socket of testnats and
// returns its stream sequence (the JetStream acknowledgement).
func publish(t *testing.T, s *testnats.Server, subject, payload string) uint64 {
	t.Helper()
	reply, err := s.Request(subject, []byte(payload))
	if err != nil {
		t.Fatalf("publish on %s: %v", subject, err)
	}
	var ack struct {
		Seq   uint64 `json:"seq"`
		Error any    `json:"error"`
	}
	if err := json.Unmarshal(reply, &ack); err != nil || ack.Error != nil || ack.Seq == 0 {
		t.Fatalf("publish on %s: %q %v", subject, reply, err)
	}
	return ack.Seq
}

// fetchAck fetches the next message of the durable consumer name over a raw
// socket, acks it, and returns its payload.
func fetchAck(t *testing.T, s *testnats.Server, name string) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(s.URL(), "nats://"), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	r := bufio.NewReader(conn)
	if line, err := r.ReadString('\n'); err != nil || !strings.HasPrefix(line, "INFO ") {
		t.Fatalf("no INFO: %q %v", line, err)
	}
	connect, _ := json.Marshal(map[string]any{"verbose": false, "pedantic": false, "user": testnats.User, "pass": testnats.Password, "protocol": 1})
	const inbox = "_INBOX.cb23"
	req := `{"batch":1,"expires":5000000000}`
	fmt.Fprintf(conn, "CONNECT %s\r\nSUB %s 1\r\nPUB $JS.API.CONSUMER.MSG.NEXT.AEGIS.%s %s %d\r\n%s\r\n", connect, inbox, name, inbox, len(req), req)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("fetch from %s: %v", name, err)
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "-ERR"):
			t.Fatalf("fetch from %s: %s", name, line)
		case line == "PING":
			_, _ = io.WriteString(conn, "PONG\r\n")
		case strings.HasPrefix(line, "MSG "), strings.HasPrefix(line, "HMSG "):
			f := strings.Fields(line)
			n, _ := strconv.Atoi(f[len(f)-1])
			buf := make([]byte, n+2)
			if _, err := io.ReadFull(r, buf); err != nil {
				t.Fatal(err)
			}
			if f[0] != "MSG" || len(f) != 5 || !strings.HasPrefix(f[3], "$JS.ACK.") {
				t.Fatalf("fetch from %s: no message: %q %q", name, line, buf[:n])
			}
			fmt.Fprintf(conn, "PUB %s 4\r\n+ACK\r\nPING\r\n", f[3])
			for {
				l, err := r.ReadString('\n')
				if err != nil {
					t.Fatalf("ack on %s: %v", name, err)
				}
				if strings.HasPrefix(l, "PONG") {
					return string(buf[:n])
				}
				if strings.HasPrefix(l, "-ERR") {
					t.Fatalf("ack on %s: %s", name, l)
				}
			}
		}
	}
}

// TestConsumerReuse verifies that durable consumers are reused only when their
// required settings remain compatible.
// See openspec/specs/event-bus/spec.md, IF-8.
func TestConsumerReuse(t *testing.T) {
	s := testnats.Start(t)
	// The stream and the buckets: a core on an empty procedures directory.
	empty := testConfig(s, "127.0.0.1:0")
	empty.ProceduresDir = t.TempDir()
	first := startCore(t, empty, Options{})
	if err := first.stop(); err != nil {
		t.Fatalf("first core: %v", err)
	}

	// Each durable uses the handler name, explicit acknowledgement, a 30-second
	// ack wait, 20 maximum deliveries, one pending acknowledgement, and deliver-new.
	// See openspec/specs/event-bus/spec.md, IF-8.
	subjects := map[string]string{linkingName: "aegis.alert", ticketName: linkSubject, closureName: closeSubject}
	created := map[string]time.Time{}
	for _, name := range []string{linkingName, ticketName, closureName} {
		cfg := map[string]any{
			"durable_name": name, "filter_subject": subjects[name], "ack_policy": "explicit",
			"ack_wait": int64(30 * time.Second), "max_deliver": 20, "max_ack_pending": 1, "deliver_policy": "new",
		}
		if err := s.JS("CONSUMER.CREATE.AEGIS."+name, map[string]any{"stream_name": "AEGIS", "config": cfg}, nil); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		created[name] = consumer(t, s, name).Created
	}

	// Messages already acked: two per consumer, which the core must never see.
	acked := map[string][]uint64{}
	for _, name := range []string{linkingName, ticketName, closureName} {
		for i := range 2 {
			p := fmt.Sprintf(`{"cb23":"acked %d"}`, i)
			acked[name] = append(acked[name], publish(t, s, subjects[name], p))
			if got := fetchAck(t, s, name); got != p {
				t.Fatalf("%s fetched %q, want %q", name, got, p)
			}
		}
		eventually(t, 5*time.Second, name+" acked both", func() bool { return consumer(t, s, name).AckFloor.ConsumerSeq == 2 })
	}

	// The state the pending messages need, then one pending message each, each
	// of a path that ends as a success with one line.
	publish(t, s, "$KV.aegis_records.record.cb23",
		`{"id":"cb23","body":{"alerts":[{"status":"resolved","labels":{"alertname":"CB23"}}]}}`)
	publish(t, s, "$KV.aegis.link.cb23", `{"state":"closed","ticket":"T1","episode":"7"}`)
	pending := map[string]uint64{
		linkingName: publish(t, s, "aegis.alert", `{"record":"record.cb23","alert":0}`),
		ticketName:  publish(t, s, linkSubject, `{"link":"link.cb23","record":"record.cb23","alert":0}`),
		closureName: publish(t, s, closeSubject, `{"issue":"T1","resolved":false}`),
	}
	lineOf := map[string]string{linkingName: "alert not linked", ticketName: "ticket skipped", closureName: "closure skipped"}

	c := startCore(t, testConfig(s, "127.0.0.1:0"), Options{})
	for _, name := range []string{linkingName, ticketName, closureName} {
		eventually(t, 10*time.Second, name+" acked the pending message", func() bool {
			ci := consumer(t, s, name)
			return ci.AckFloor.StreamSeq == pending[name] && ci.NumAckPending == 0
		})
	}
	time.Sleep(500 * time.Millisecond) // room for a wrong extra delivery
	for _, name := range []string{linkingName, ticketName, closureName} {
		ci := consumer(t, s, name)
		if !ci.Created.Equal(created[name]) {
			t.Fatalf("%s created %v, was %v: not the same consumer", name, ci.Created, created[name])
		}
		if ci.Delivered.ConsumerSeq != 3 || ci.Delivered.StreamSeq != pending[name] || ci.NumRedelivered != 0 {
			t.Fatalf("%s delivered %+v redelivered %d, want the pending message once after the two acked", name, ci.Delivered, ci.NumRedelivered)
		}
		var seqs []string
		for _, l := range logcheck.Find(c.log.String(), lineOf[name]) {
			if l.String("consumer") == name {
				seqs = append(seqs, l.String("seq"))
			}
		}
		if len(seqs) != 1 || seqs[0] != strconv.FormatUint(pending[name], 10) {
			t.Fatalf("%s %q lines with seq %v, want one with %d (acked %v never)", name, lineOf[name], seqs, pending[name], acked[name])
		}
	}
	for _, msg := range []string{"handler failed, message will be redelivered", "message abandoned"} {
		if c.log.has(msg) {
			t.Fatalf("a %q line:\n%s", msg, c.log)
		}
	}
}
