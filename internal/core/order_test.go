package core

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
)

// consumerInfo is the part of a consumer's info the core tests read.
type consumerInfo struct {
	Created time.Time `json:"created"`
	Config  struct {
		Durable       string        `json:"durable_name"`
		FilterSubject string        `json:"filter_subject"`
		AckPolicy     string        `json:"ack_policy"`
		AckWait       time.Duration `json:"ack_wait"`
		MaxDeliver    int           `json:"max_deliver"`
		MaxAckPending int           `json:"max_ack_pending"`
		DeliverPolicy string        `json:"deliver_policy"`
	} `json:"config"`
	Delivered struct {
		ConsumerSeq uint64 `json:"consumer_seq"`
		StreamSeq   uint64 `json:"stream_seq"`
	} `json:"delivered"`
	AckFloor struct {
		ConsumerSeq uint64 `json:"consumer_seq"`
		StreamSeq   uint64 `json:"stream_seq"`
	} `json:"ack_floor"`
	NumAckPending  int    `json:"num_ack_pending"`
	NumRedelivered int    `json:"num_redelivered"`
	NumPending     uint64 `json:"num_pending"`
}

func consumer(t *testing.T, s *testnats.Server, name string) consumerInfo {
	t.Helper()
	var ci consumerInfo
	if err := s.JS("CONSUMER.INFO.AEGIS."+name, nil, &ci); err != nil {
		t.Fatalf("consumer %s: %v", name, err)
	}
	return ci
}

// startedOrder is the consumers of the "consumer started" lines written
// before "listening", in order. The listener's address reaches startCore
// before the "listening" line is written, so it waits for that line first.
func startedOrder(t *testing.T, lb *logBuf) []string {
	t.Helper()
	eventually(t, 10*time.Second, "the listening line", func() bool { return lb.has("listening") })
	log := lb.String()
	var out []string
	for _, raw := range logcheck.Lines(log) {
		l, err := logcheck.Parse([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		if l.Msg == "listening" {
			return out
		}
		if l.Msg == "consumer started" {
			out = append(out, l.String("consumer"))
		}
	}
	t.Fatalf("no listening line:\n%s", log)
	return nil
}

// wantSettings fails unless the durable consumer has the required runtime
// settings on subject.
// See openspec/specs/event-bus/spec.md, IF-8.
func wantSettings(t *testing.T, s *testnats.Server, name, subject string) {
	t.Helper()
	c := consumer(t, s, name).Config
	if c.Durable != name || c.FilterSubject != subject || c.AckPolicy != "explicit" || c.MaxAckPending != 1 ||
		c.AckWait != 30*time.Second || c.MaxDeliver != 20 || c.DeliverPolicy != "new" {
		t.Fatalf("consumer %s settings %+v, want durable %s on %s, explicit ack, max ack pending 1, ack wait 30s, max deliver 20, deliver new",
			name, c, name, subject)
	}
}

// busProc is a bus-triggered test procedure on subject; publish, when not
// empty, is the subject of its one publish_event step.
func busProc(name, subject, publish string) string {
	s := fmt.Sprintf("name: %s\nlisten:\n  subject: %s\nsteps:\n  - name: seen\n    do: compute\n    value: 'input.id'\n", name, subject)
	if publish != "" {
		s += fmt.Sprintf("  - do: publish_event\n    subject: %s\n    raw: 'input.raw'\n", publish)
	}
	return s
}

// httpProc is an HTTP-triggered test procedure that publishes on publish.
func httpProc(name, path, publish string) string {
	return fmt.Sprintf("name: %s\nlisten:\n  http: %s\nsteps:\n  - do: publish_event\n    subject: %s\n    raw: 'input.raw'\n", name, path, publish)
}

// TestConsumerOrderRule verifies dependency ordering, deterministic tie
// breaking, and one serial durable consumer per bus procedure.
// See openspec/specs/procedure-runtime/spec.md, PRC-19.
// See openspec/specs/event-bus/spec.md, IF-8 and IF-9.
func TestConsumerOrderRule(t *testing.T) {
	t.Run("now_files", func(t *testing.T) {
		s := testnats.Start(t)
		c := startCore(t, testConfig(s, "127.0.0.1:0"), Options{})
		if got := startedOrder(t, c.log); !slices.Equal(got, []string{"linking", "closure", "ticket"}) {
			t.Fatalf("consumer started order %v, want [linking closure ticket]", got)
		}
		wantSettings(t, s, "linking", "aegis.alert")
		wantSettings(t, s, "closure", "aegis.youtrack")
		wantSettings(t, s, "ticket", "aegis.link")
	})

	for _, tc := range []struct {
		name  string
		files map[string]string
		want  []string
		subj  map[string]string
	}{
		{
			// b_lis listens on the subject a_pub publishes on: the listener first,
			// although the names would give a_pub first; x_src heads as the one
			// procedure on no published subject.
			name: "listener_before_publisher",
			files: map[string]string{
				"x.yaml": busProc("x_src", "aegis.o1.s0", "aegis.o1.s1"),
				"a.yaml": busProc("a_pub", "aegis.o1.s1", "aegis.o1.s2"),
				"b.yaml": busProc("b_lis", "aegis.o1.s2", ""),
			},
			want: []string{"x_src", "b_lis", "a_pub"},
		},
		{
			// Two publishers of one subject: its listener before both; the
			// publishers' own subjects are published by HTTP procedures.
			name: "several_publishers",
			files: map[string]string{
				"m.yaml":  busProc("m_lis", "aegis.o2.t1", ""),
				"c.yaml":  busProc("c_pub", "aegis.o2.t2", "aegis.o2.t1"),
				"d.yaml":  busProc("d_pub", "aegis.o2.t3", "aegis.o2.t1"),
				"h1.yaml": httpProc("h1", "/v1/o2h1", "aegis.o2.t2"),
				"h2.yaml": httpProc("h2", "/v1/o2h2", "aegis.o2.t3"),
			},
			want: []string{"m_lis", "c_pub", "d_pub"},
		},
		{
			// Publishers in a circle: by name.
			name: "circle_by_name",
			files: map[string]string{
				"1.yaml": busProc("q_b", "aegis.o3.u2", "aegis.o3.u1"),
				"2.yaml": busProc("q_a", "aegis.o3.u1", "aegis.o3.u2"),
			},
			want: []string{"q_a", "q_b"},
		},
		{
			// Procedures on no published subject first, by name, before a
			// procedure whose name comes first.
			name: "unpublished_first_by_name",
			files: map[string]string{
				"1.yaml": busProc("n_b", "aegis.o4.v1", "aegis.o4.v0"),
				"2.yaml": busProc("n_a", "aegis.o4.v2", ""),
				"3.yaml": busProc("a_late", "aegis.o4.v0", ""),
			},
			want: []string{"n_a", "n_b", "a_late"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testnats.Start(t)
			cfg := testConfig(s, "127.0.0.1:0")
			cfg.ProceduresDir = writeProcs(t, tc.files)
			c := startCore(t, cfg, Options{})
			if got := startedOrder(t, c.log); !slices.Equal(got, tc.want) {
				t.Fatalf("consumer started order %v, want %v", got, tc.want)
			}
			// Each consumer on the subject its procedure listens to.
			listened := map[string]string{}
			for _, f := range tc.files {
				if m := listenRe.FindStringSubmatch(f); m != nil {
					listened[m[1]] = m[2]
				}
			}
			for _, name := range tc.want {
				wantSettings(t, s, name, listened[name])
			}
		})
	}

	t.Run("one_subject_two_consumers", func(t *testing.T) {
		s := testnats.Start(t)
		cfg := testConfig(s, "127.0.0.1:0")
		cfg.ProceduresDir = writeProcs(t, map[string]string{
			"a.yaml": busProc("two_a", "aegis.two", ""),
			"b.yaml": busProc("two_b", "aegis.two", ""),
		})
		c := startCore(t, cfg, Options{})
		if got := startedOrder(t, c.log); !slices.Equal(got, []string{"two_a", "two_b"}) {
			t.Fatalf("consumer started order %v, want [two_a two_b]", got)
		}
		wantSettings(t, s, "two_a", "aegis.two")
		wantSettings(t, s, "two_b", "aegis.two")
		const n = 3
		for i := range n {
			if _, err := s.Request("aegis.two", []byte(`{"n":`+strconv.Itoa(i)+`}`)); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
		for _, name := range []string{"two_a", "two_b"} {
			eventually(t, 10*time.Second, name+" acked every event", func() bool {
				ci := consumer(t, s, name)
				return ci.AckFloor.ConsumerSeq == n && ci.NumAckPending == 0 && ci.NumPending == 0
			})
			if ci := consumer(t, s, name); ci.Delivered.ConsumerSeq != n || ci.NumRedelivered != 0 {
				t.Fatalf("%s delivered %+v, redelivered %d; want each of the %d events once", name, ci.Delivered, ci.NumRedelivered, n)
			}
		}
	})
}

// listenRe takes the name and the listened subject of a busProc file.
var listenRe = regexp.MustCompile(`^name: (\S+)\nlisten:\n  subject: (\S+)\n`)
