package runner

import (
	"testing"
	"time"
)

// serverDeliveries reads, from the server side, when the stream stored the
// message seq (its first delivery cannot be sent earlier) and when the durable
// consumer name last sent a delivery, with that delivery's consumer sequence.
// Both times are server clocks, so the load of the test process cannot move them.
func (e *embedded) serverDeliveries(t *testing.T, name string, seq uint64) (stored, lastSent time.Time, delivered uint64) {
	t.Helper()
	var m struct {
		Message struct {
			Time time.Time `json:"time"`
		} `json:"message"`
	}
	if err := e.srv.JS("STREAM.MSG.GET."+streamName, map[string]uint64{"seq": seq}, &m); err != nil {
		t.Fatal(err)
	}
	var ci struct {
		Delivered struct {
			ConsumerSeq uint64    `json:"consumer_seq"`
			LastActive  time.Time `json:"last_active"`
		} `json:"delivered"`
	}
	if err := e.srv.JS("CONSUMER.INFO."+streamName+"."+name, nil, &ci); err != nil {
		t.Fatal(err)
	}
	return m.Message.Time, ci.Delivered.LastActive, ci.Delivered.ConsumerSeq
}

// nakStream is the stream that keeps the server's nak advisories
// ($JS.EVENT.ADVISORY.CONSUMER.MSG_NAKED.<stream>.<consumer>, published for
// every nak, with or without a delay), so a test can assert that no consumer
// sent one.
const nakStream = "NAKS"

// watchNaks creates nakStream on the embedded server.
func (e *embedded) watchNaks(t *testing.T) {
	t.Helper()
	cfg := map[string]any{
		"name":     nakStream,
		"subjects": []string{"$JS.EVENT.ADVISORY.CONSUMER.MSG_NAKED." + streamName + ".>"},
		"storage":  "memory",
	}
	if err := e.srv.JS("STREAM.CREATE."+nakStream, cfg, nil); err != nil {
		t.Fatal(err)
	}
}

// naks is the number of nak advisories nakStream holds.
func (e *embedded) naks(t *testing.T) uint64 {
	t.Helper()
	info, err := e.srv.Stream(nakStream)
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}
