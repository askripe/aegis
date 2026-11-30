package dryrun_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/dryrun"
)

func TestDryRunCreateIssueIdentitySurvivesRestartAndReplay(t *testing.T) {
	ctx := context.Background()
	effects := newMemoryStore()
	bus := &shadowBus{}

	first := newDryRunForTest(t, effects, bus)
	runDryRunCommand(t, ctx, first, validCommand("restart-one"), 1)
	firstResult := dryRunResultForCommand(t, bus, "restart-one")
	if firstResult.Output["issue"] != "SHADOW-1" {
		t.Fatalf("first shadow issue = %v, want SHADOW-1", firstResult.Output["issue"])
	}

	// A new effector process starts with no in-memory counter state. Its next
	// command must not reuse the identity persisted by the previous process.
	second := newDryRunForTest(t, effects, bus)
	runDryRunCommand(t, ctx, second, validCommand("restart-two"), 2)
	secondResult := dryRunResultForCommand(t, bus, "restart-two")
	if secondResult.Output["issue"] != "SHADOW-2" {
		t.Fatalf("post-restart shadow issue = %v, want SHADOW-2", secondResult.Output["issue"])
	}

	// A crash can leave a durable done record without a delivered answer. A new
	// process must republish that authoritative result without allocating again.
	third := newDryRunForTest(t, effects, bus)
	runDryRunCommand(t, ctx, third, validCommand("restart-two"), 3)
	replayed := dryRunResultForCommand(t, bus, "restart-two")
	if replayed.Output["issue"] != secondResult.Output["issue"] {
		t.Fatalf("replayed issue = %v, want original %v", replayed.Output["issue"], secondResult.Output["issue"])
	}
	if got := effects.count(t, "done."); got != 2 {
		t.Fatalf("done records after restart replay = %d, want two", got)
	}

	runDryRunCommand(t, ctx, third, validCommand("restart-three"), 4)
	thirdResult := dryRunResultForCommand(t, bus, "restart-three")
	if thirdResult.Output["issue"] != "SHADOW-3" {
		t.Fatalf("done replay consumed an identity: next issue = %v, want SHADOW-3", thirdResult.Output["issue"])
	}
}

func TestDryRunCreateIssueIdentityIsUniqueAcrossConcurrentInstances(t *testing.T) {
	ctx := context.Background()
	effects := newMemoryStore()
	bus := &shadowBus{}
	const instanceCount = 3
	const commandsPerInstance = 6

	instances := make([]*dryrun.Effector, instanceCount)
	for i := range instances {
		instances[i] = newDryRunForTest(t, effects, bus)
	}
	type invocation struct {
		command  effector.Command
		instance *dryrun.Effector
		seq      uint64
	}
	invocations := make([]invocation, 0, instanceCount*commandsPerInstance)
	for i, instance := range instances {
		for j := 0; j < commandsPerInstance; j++ {
			id := fmt.Sprintf("concurrent-%d-%d", i, j)
			invocations = append(invocations, invocation{command: validCommand(id), instance: instance, seq: uint64(len(invocations) + 1)})
		}
	}

	start := make(chan struct{})
	errorsByCommand := make(chan error, len(invocations))
	var wg sync.WaitGroup
	for _, item := range invocations {
		item := item
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			delivery := &testDelivery{data: shadowCommandForConcurrentTest(item.command), seq: item.seq, delivered: 1}
			if err := item.instance.Handle(ctx, delivery); err != nil {
				errorsByCommand <- fmt.Errorf("%s: %w", item.command.CmdID, err)
				return
			}
			if delivery.acks != 1 || delivery.terms != 0 || len(delivery.naks) != 0 {
				errorsByCommand <- fmt.Errorf("%s: settlement ack=%d term=%d nak=%v", item.command.CmdID, delivery.acks, delivery.terms, delivery.naks)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errorsByCommand)
	for err := range errorsByCommand {
		t.Error(err)
	}
	if t.Failed() {
		t.FailNow()
	}

	issues := make(map[string]string, len(invocations))
	for _, item := range invocations {
		result := dryRunResultForCommand(t, bus, item.command.CmdID)
		issue, ok := result.Output["issue"].(string)
		if !ok || !strings.HasPrefix(issue, "SHADOW-") {
			t.Fatalf("command %s issue = %#v, want SHADOW-<n>", item.command.CmdID, result.Output["issue"])
		}
		if previous, exists := issues[issue]; exists {
			t.Fatalf("commands %s and %s allocated duplicate issue %s", previous, item.command.CmdID, issue)
		}
		issues[issue] = item.command.CmdID
	}
	if len(issues) != len(invocations) {
		t.Fatalf("unique issues = %d, want %d", len(issues), len(invocations))
	}
	if got := effects.count(t, "done."); got != len(invocations) {
		t.Fatalf("done records = %d, want %d", got, len(invocations))
	}
}

func newDryRunForTest(t *testing.T, effects *memoryStore, bus *shadowBus) *dryrun.Effector {
	t.Helper()
	local, err := dryrun.New(effects, effectorPublisher{bus: bus}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	local.SetNow(func() time.Time { return dryRunNow })
	return local
}

func runDryRunCommand(t *testing.T, ctx context.Context, local *dryrun.Effector, command effector.Command, seq uint64) {
	t.Helper()
	delivery := &testDelivery{data: shadowCommand(t, command), seq: seq, delivered: 1}
	if err := local.Handle(ctx, delivery); err != nil {
		t.Fatalf("handle %s: %v", command.CmdID, err)
	}
	if delivery.acks != 1 || delivery.terms != 0 || len(delivery.naks) != 0 {
		t.Fatalf("settlement for %s = ack %d term %d nak %v", command.CmdID, delivery.acks, delivery.terms, delivery.naks)
	}
}

func dryRunResultForCommand(t *testing.T, bus *shadowBus, cmdID string) effector.Result {
	t.Helper()
	publications := bus.subjects("aegis.shadow.res.ticket")
	for i := len(publications) - 1; i >= 0; i-- {
		var result effector.Result
		if err := json.Unmarshal(publications[i].Data, &result); err != nil {
			t.Fatalf("decode result: %v", err)
		}
		if result.CmdID == cmdID {
			return result
		}
	}
	t.Fatalf("no result for command %s", cmdID)
	return effector.Result{}
}

// shadowCommandForConcurrentTest avoids calling testing helpers from worker
// goroutines while retaining the common command encoder and shadow reply rewrite.
func shadowCommandForConcurrentTest(command effector.Command) []byte {
	raw, err := effector.EncodeCommand(command)
	if err != nil {
		panic(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		panic(err)
	}
	fields["reply_to"], _ = json.Marshal("aegis.shadow.res." + command.Caller.Type)
	raw, err = json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	return raw
}
