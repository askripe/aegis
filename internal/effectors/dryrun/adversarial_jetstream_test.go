package dryrun_test

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/dryrun"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestDryRunCreateIssueIdentityWithJetStream(t *testing.T) {
	ctx := context.Background()
	server := testnats.Start(t)
	conn, err := natsx.OpenRole(ctx, natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", Replicas: 1, DryRun: true,
	}, natsx.RoleEffector)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	effects, err := conn.Store("shadow_effects")
	if err != nil {
		t.Fatal(err)
	}

	nc, err := nats.Connect(server.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	publisher := jetStreamDryRunPublisher{js: js}
	first, err := dryrun.New(effects, publisher, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	first.SetNow(func() time.Time { return dryRunNow })
	runDryRunCommand(t, ctx, first, validCommand("jetstream-restart-one"), 1)

	// Use the same durable bucket through a fresh effector, just as a restarted
	// Deployment would. The real key policy and CAS implementation must preserve
	// monotonic identities without any in-memory handoff.
	second, err := dryrun.New(effects, publisher, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	second.SetNow(func() time.Time { return dryRunNow })
	runDryRunCommand(t, ctx, second, validCommand("jetstream-restart-two"), 2)

	for cmdID, want := range map[string]string{
		"jetstream-restart-one": "SHADOW-1",
		"jetstream-restart-two": "SHADOW-2",
	} {
		entry, err := effects.Get(ctx, "done."+cmdID)
		if err != nil {
			t.Fatalf("read %s: %v", cmdID, err)
		}
		result, err := effector.DecodeResult(entry.Value)
		if err != nil {
			t.Fatalf("decode %s: %v", cmdID, err)
		}
		if result.Status != effector.StatusOK || result.Output["issue"] != want {
			t.Fatalf("stored result for %s = %+v, want issue %s", cmdID, result, want)
		}
	}
	if _, err := effects.Get(ctx, "mark.dryrun.create_issue.counter"); err != nil {
		t.Fatalf("real shadow effects policy rejected the durable counter: %v", err)
	}
}

type jetStreamDryRunPublisher struct{ js jetstream.JetStream }

func (p jetStreamDryRunPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	ack, err := p.js.Publish(ctx, subject, data, jetstream.WithMsgID(msgID))
	if err != nil {
		return 0, err
	}
	return ack.Sequence, nil
}
