package testecho

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func TestTestEchoManifestsValidate(t *testing.T) {
	started := time.Date(2026, time.November, 24, 1, 0, 0, 0, time.UTC)
	manifest := Manifest("testecho-unit-1", "0.1.0", started)
	server := testnats.Start(t)
	conn, err := natsx.OpenRole(context.Background(), natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password, Replicas: 1,
	}, natsx.RoleEffector)
	if err != nil {
		t.Fatalf("open registry stores: %v", err)
	}
	defer conn.Close()
	registryStore, ok := conn.Bucket(store.KindRegistry)
	if !ok {
		t.Fatal("registry store is not configured")
	}
	catalogStore, ok := conn.Bucket(store.KindCatalog)
	if !ok {
		t.Fatal("catalog store is not configured")
	}
	agent, err := registry.NewAgent(registryStore, catalogStore, registry.Config{})
	if err != nil {
		t.Fatalf("create registry agent: %v", err)
	}
	registerErr := agent.RegisterEffector(context.Background(), manifest)
	closeErr := agent.Close(context.Background())
	if registerErr != nil {
		t.Fatalf("registry manifest invalid: %v", registerErr)
	}
	if closeErr != nil {
		t.Fatalf("close registry agent: %v", closeErr)
	}
	operation := manifest.Ops[Op]
	if operation.Class != registry.ClassRead || operation.Reconcile != nil {
		t.Fatalf("echo class = %s reconcile = %v, want read without reconcile", operation.Class, operation.Reconcile)
	}
	// The processor-side OperationManifest is accepted by the production
	// effector.NewProcessor in the internal/e2e.TestTask27* rigs
	// (internal/e2e/testecho_e2e_test.go); the registration-shaped manifest is
	// validated above by the registry, the validator the binary runs (REG-3).
	if CommandSubject() != "aegis.cmd."+Target+"."+Op {
		t.Fatalf("command subject = %s", CommandSubject())
	}
}

func TestTestEchoEchoesDeclaredFields(t *testing.T) {
	external := New()
	command := effector.Command{
		Target: Target, Op: Op,
		Args: map[string]any{"name": "aegis-0123456789abcdef-latency.png"},
	}
	identity, failure := external.Identify(command)
	if failure != nil || identity.Name != "aegis-0123456789abcdef-latency.png" {
		t.Fatalf("identity = %+v failure = %+v", identity, failure)
	}
	outcome := external.Execute(context.Background(), effector.Request{Command: command})
	if outcome.Failure != nil {
		t.Fatalf("echo failed: %+v", outcome.Failure)
	}
	if outcome.Output["outcome"] != "ok" || outcome.Output["echo_of"] != "aegis-0123456789abcdef-latency.png" {
		t.Fatalf("echo output = %#v", outcome.Output)
	}
	executions := external.Executions()
	if len(executions) != 1 || executions[0].CmdID != "" || executions[0].Name != "aegis-0123456789abcdef-latency.png" {
		t.Fatalf("executions = %+v", executions)
	}
}

func TestTestEchoRejectsMissingIdentity(t *testing.T) {
	external := New()
	if _, failure := external.Identify(effector.Command{Target: Target, Op: Op, Args: map[string]any{}}); failure == nil {
		t.Fatal("missing name identity was accepted")
	}
	outcome := external.Execute(context.Background(), effector.Request{Command: effector.Command{Target: Target, Op: Op}})
	if outcome.Failure == nil || outcome.Failure.Class != effector.ClassInvalid {
		t.Fatalf("missing name outcome = %+v", outcome.Failure)
	}
	if executions := external.Executions(); len(executions) != 0 {
		t.Fatalf("rejected command executed: %+v", executions)
	}
}

func TestTestEchoHoldKeepsIdentityUntilRelease(t *testing.T) {
	external := New()
	external.Hold()
	command := effector.Command{Target: Target, Op: Op, Args: map[string]any{"name": "rearm-echo"}}
	done := make(chan effector.AttemptResult, 1)
	go func() {
		done <- external.Execute(context.Background(), effector.Request{Command: command})
	}()
	deadline := time.After(2 * time.Second)
	for {
		if arrivals := external.Arrivals(); len(arrivals) == 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("held command did not arrive")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	select {
	case outcome := <-done:
		t.Fatalf("held execution finished before release: %+v", outcome)
	default:
	}
	external.Release()
	select {
	case outcome := <-done:
		if outcome.Failure != nil || outcome.Output["echo_of"] != "rearm-echo" {
			t.Fatalf("released outcome = %+v", outcome)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("release did not let the execution finish")
	}
	// A later execution after release runs without holding.
	second := external.Execute(context.Background(), effector.Request{Command: command})
	if second.Failure != nil {
		t.Fatalf("post-release execution failed: %+v", second.Failure)
	}
	if executions := external.Executions(); len(executions) != 2 {
		t.Fatalf("executions = %d, want 2", len(executions))
	}
}
