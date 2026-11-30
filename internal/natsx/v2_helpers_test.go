package natsx

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

func openV2Test(t *testing.T, role Role, change func(*Config)) (*Conn, *testnats.Server, *logBuf) {
	t.Helper()
	s := testnats.Start(t)
	lb := &logBuf{}
	cfg := testConfig(s, lb)
	cfg.Role = role
	cfg.Replicas = 1
	if change != nil {
		change(&cfg)
	}
	c, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open v2 role %s: %v\n%s", role, err, lb.String())
	}
	t.Cleanup(c.Close)
	return c, s, lb
}

func v2TestStreamConfig(cfg Config) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:       cfg.Stream,
		Subjects:   []string{StreamSubjects},
		Storage:    jetstream.FileStorage,
		MaxAge:     StreamTTL,
		MaxBytes:   configuredMaxBytes(cfg, store.KindStream),
		Discard:    jetstream.DiscardNew,
		Duplicates: cfg.DuplicateWindow,
		Replicas:   cfg.Replicas,
	}
}

func prepareIngress(t *testing.T, change func(*Config, *jetstream.StreamConfig)) (*testnats.Server, *logBuf, Config) {
	t.Helper()
	s := testnats.Start(t)
	lb := &logBuf{}
	cfg := testConfig(s, lb)
	cfg.Role = RoleIngress
	cfg.Replicas = 1
	if err := validateV2Config(&cfg); err != nil {
		t.Fatalf("validate ingress config: %v", err)
	}
	sc := v2TestStreamConfig(cfg)
	if change != nil {
		change(&cfg, &sc)
	}
	js := inspect(t, s)
	createStream(t, js, sc)
	if _, err := js.CreateConsumer(context.Background(), cfg.Stream, jetstream.ConsumerConfig{
		Durable:       cfg.StageConsumer,
		FilterSubject: "aegis.in.alertmanager.notification",
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxAckPending: 32,
	}); err != nil {
		t.Fatalf("create stage-ingest: %v", err)
	}
	return s, lb, cfg
}

func streamNames(t *testing.T, s *testnats.Server) []string {
	t.Helper()
	var reply struct {
		Streams []string `json:"streams"`
	}
	if err := s.JS("STREAM.NAMES", nil, &reply); err != nil {
		t.Fatalf("stream names: %v", err)
	}
	return reply.Streams
}

func lastStoreMessage(t *testing.T, c *Conn, bucket, key string) *jetstream.RawStreamMsg {
	t.Helper()
	stream, err := c.js.Stream(context.Background(), "KV_"+bucket)
	if err != nil {
		t.Fatalf("bucket stream %s: %v", bucket, err)
	}
	message, err := stream.GetLastMsgForSubject(context.Background(), "$KV."+bucket+"."+key)
	if err != nil {
		t.Fatalf("last value %s/%s: %v", bucket, key, err)
	}
	return message
}

func mustV2Store(t *testing.T, c *Conn, kind string) store.Store {
	t.Helper()
	s, err := c.Store(kind)
	if err != nil {
		t.Fatalf("Store(%s): %v", kind, err)
	}
	return s
}

func mustList(t *testing.T, s store.Store, prefix string) []store.Entry {
	t.Helper()
	entries, err := store.List(context.Background(), s, prefix)
	if err != nil {
		t.Fatalf("List(%q): %v", prefix, err)
	}
	return entries
}

func publishV2(t *testing.T, c *Conn, publication bus.Publication) bus.PublishResult {
	t.Helper()
	result, err := c.BusV2().PublishMessage(context.Background(), publication)
	if err != nil {
		t.Fatalf("PublishMessage(%s): %v", publication.Subject, err)
	}
	return result
}

func validTestTrace(seed byte) bus.TraceContext {
	traceID := strings.Repeat(fmt.Sprintf("%02x", seed), 16)
	spanID := strings.Repeat(fmt.Sprintf("%02x", seed+1), 8)
	return bus.TraceContext{Traceparent: "00-" + traceID + "-" + spanID + "-01", Tracestate: "vendor=opaque"}
}

func eventuallyWithin(t *testing.T, what string, condition func() bool) {
	t.Helper()
	eventually(t, 10*time.Second, what, condition)
}
