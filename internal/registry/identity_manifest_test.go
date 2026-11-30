package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func TestREG2InstanceIdentity(t *testing.T) {
	t.Run("Pod name used", func(t *testing.T) {
		const pod = "aegis-eff-youtrack-6d8c-4kq2"
		id, err := MakeInstanceID(pod, "", bytes.NewReader(nil))
		requireNoError(t, err)
		if id != pod {
			t.Fatalf("instance id = %q", id)
		}
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		agent, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		manifest := testManifest("youtrack", id, "1.0.0")
		requireNoError(t, agent.RegisterEffector(context.Background(), manifest))
		_, err = registryStore.Get(context.Background(), "eff.youtrack."+pod)
		requireNoError(t, err)
		requireNoError(t, agent.Close(context.Background()))
	})

	t.Run("Container restart in the same pod", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		clock := newTestClock(testStarted.Add(5 * time.Second))
		old := testManifest("hostcore", "aegis-host-0", "1.0.0")
		old.StartedAt = testStarted
		data, _ := json.Marshal(LiveManifest{Manifest: old, HeartbeatSeq: 4, Heartbeat: 10000})
		revision, err := registryStore.Create(context.Background(), "eff.hostcore.aegis-host-0", data)
		requireNoError(t, err)
		agent, err := NewAgent(registryStore, catalogStore, testConfig(clock))
		requireNoError(t, err)
		agent.wait = func(ctx context.Context, ttl time.Duration) error {
			if ttl != 30*time.Second {
				t.Fatalf("collision wait = %s", ttl)
			}
			clock.Advance(ttl)
			return nil
		}
		restarted := old
		restarted.StartedAt = testStarted.Add(5 * time.Second)
		requireNoError(t, agent.RegisterEffector(context.Background(), restarted))
		entry, err := registryStore.Get(context.Background(), "eff.hostcore.aegis-host-0")
		requireNoError(t, err)
		if entry.Revision <= revision {
			t.Fatalf("restart did not overwrite revision %d", revision)
		}
		requireNoError(t, agent.Close(context.Background()))
	})

	t.Run("Advancing live revision rejects duplicate", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		clock := newTestClock(testStarted)
		old := testManifest("youtrack", "duplicate-0", "1.0.0")
		data, _ := json.Marshal(LiveManifest{Manifest: old, HeartbeatSeq: 1, Heartbeat: 10000})
		key := "eff.youtrack.duplicate-0"
		revision, err := registryStore.Create(context.Background(), key, data)
		requireNoError(t, err)
		agent, err := NewAgent(registryStore, catalogStore, testConfig(clock))
		requireNoError(t, err)
		agent.wait = func(ctx context.Context, ttl time.Duration) error {
			newer, _ := json.Marshal(LiveManifest{Manifest: old, HeartbeatSeq: 2, Heartbeat: 10000})
			_, updateErr := registryStore.Update(context.Background(), key, newer, revision)
			return updateErr
		}
		newInstance := old
		newInstance.StartedAt = old.StartedAt.Add(time.Second)
		err = agent.RegisterEffector(context.Background(), newInstance)
		var startErr *StartError
		if !errors.As(err, &startErr) || startErr.Reason != "instance_id_in_use" || !errors.Is(err, ErrInstanceIDInUse) {
			t.Fatalf("error = %v, want instance_id_in_use", err)
		}
	})

	t.Run("Create race still enforces the TTL collision check", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		agentA, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		agentB, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		advanceWinner := func(ctx context.Context, _ time.Duration) error {
			key := "eff.youtrack.duplicate-race"
			current, getErr := registryStore.Get(ctx, key)
			if getErr != nil {
				return getErr
			}
			_, updateErr := registryStore.Update(ctx, key, current.Value, current.Revision)
			return updateErr
		}
		agentA.wait = advanceWinner
		agentB.wait = advanceWinner
		manifestA := testManifest("youtrack", "duplicate-race", "1.0.0")
		manifestB := manifestA
		manifestB.StartedAt = manifestA.StartedAt.Add(time.Second)
		start := make(chan struct{})
		errs := make(chan error, 2)
		var wg sync.WaitGroup
		for _, registration := range []struct {
			agent    *Agent
			manifest Manifest
		}{{agentA, manifestA}, {agentB, manifestB}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- registration.agent.RegisterEffector(context.Background(), registration.manifest)
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		successes, collisions := 0, 0
		for err := range errs {
			if err == nil {
				successes++
				continue
			}
			var startErr *StartError
			if errors.As(err, &startErr) && startErr.Reason == "instance_id_in_use" {
				collisions++
			} else {
				t.Fatalf("unexpected registration error: %v", err)
			}
		}
		if successes != 1 || collisions != 1 {
			t.Fatalf("same-id create race successes=%d collisions=%d", successes, collisions)
		}
		for _, agent := range []*Agent{agentA, agentB} {
			if err := agent.Close(context.Background()); err != nil && !errors.Is(err, store.ErrRevision) {
				t.Fatalf("close after simulated heartbeat: %v", err)
			}
		}
	})

	t.Run("Generated and boundary identities", func(t *testing.T) {
		id, err := MakeInstanceID("", "Host_Example", bytes.NewReader([]byte{0x00, 0xab, 0xff}))
		requireNoError(t, err)
		if id != "host-example-00abff" || !instancePattern.MatchString(id) {
			t.Fatalf("generated id = %q", id)
		}
		if _, err := MakeInstanceID("INVALID_POD", "", nil); err == nil {
			t.Fatal("invalid POD_NAME was accepted")
		}
		longID, err := MakeInstanceID("", strings.Repeat("a", 100), bytes.NewReader([]byte{1, 2, 3}))
		requireNoError(t, err)
		if len(longID) != 63 || !strings.HasSuffix(longID, "-010203") {
			t.Fatalf("long generated id = %q", longID)
		}
	})
}

func TestREG3EffectorManifest(t *testing.T) {
	t.Run("YouTrack effector manifest", func(t *testing.T) {
		manifest := testManifest("youtrack", "eff-youtrack-0", "2.1.0")
		requireNoError(t, validateManifestThroughRegistration(t, manifest))
		comment := manifest.Ops["comment"]
		read := manifest.Ops["get_issue"]
		if comment.Class != ClassWriteNonidempotent || comment.Reconcile == nil || comment.Reconcile.Grace.Duration != 30*time.Second || read.Class != ClassRead || read.Reconcile != nil {
			t.Fatalf("operation classes/reconcile = %+v %+v", comment, read)
		}
		// E-27 / F-254 (amendment P-37): the manifest identity is the flat
		// {"youtrack_login": ...} of YTE-1/YTE-13.
		if manifest.Identity["youtrack_login"] != "aegis-bot" || comment.Limits.Rate == nil || len(comment.Limits.Rate.Policies) != 1 {
			t.Fatalf("identity or rate policies missing")
		}
		data, err := json.Marshal(manifest)
		requireNoError(t, err)
		if _, err := DecodeManifest(data); err != nil {
			t.Fatalf("published manifest does not decode: %v", err)
		}
		manifest.Identity = Identity{"kind": "youtrack", "value": "aegis-bot"}
		requireNoError(t, validateManifestThroughRegistration(t, manifest))
	})

	t.Run("Gates and rate keys published", func(t *testing.T) {
		manifest := testManifest("youtrack", "eff-youtrack-0", "2.1.0")
		if manifest.Gates["aegis_id_field"] != "open" || manifest.Gates["own_user"] != "known" {
			t.Fatalf("gates = %#v", manifest.Gates)
		}
		limits := manifest.Ops["comment"].Limits
		if len(limits.RateKeys) != 1 || limits.RateKeys[0] != "youtrack.write" || limits.HoldMax.Duration != 2*time.Second {
			t.Fatalf("comment rate limits = %+v", limits)
		}
	})

	t.Run("Write without reconcile", func(t *testing.T) {
		manifest := testManifest("youtrack", "eff-youtrack-0", "2.1.0")
		comment := manifest.Ops["comment"]
		comment.Reconcile = nil
		manifest.Ops["comment"] = comment
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		agent, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		err = agent.RegisterEffector(context.Background(), manifest)
		var startErr *StartError
		if !errors.As(err, &startErr) || startErr.Reason != "manifest_invalid" || !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("error = %v, want manifest_invalid", err)
		}
		if _, getErr := registryStore.Get(context.Background(), "eff.youtrack.eff-youtrack-0"); !errors.Is(getErr, store.ErrNotFound) {
			t.Fatal("invalid manifest registered a heartbeat")
		}
	})

	t.Run("Two-valued class rejected", func(t *testing.T) {
		manifest := testManifest("youtrack", "eff-youtrack-0", "2.1.0")
		comment := manifest.Ops["comment"]
		comment.Class = Class("write")
		manifest.Ops["comment"] = comment
		err := validateManifestThroughRegistration(t, manifest)
		if !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("class write error = %v", err)
		}
	})

	t.Run("Instance count is not written", func(t *testing.T) {
		clock := newTestClock(testStarted)
		view, _, _ := newUnitView(clock)
		catalog := testManifest("youtrack", "catalog-writer", "2.1.0")
		catalog.ReplicasMax = 4
		observeCatalogManifest(view, catalog, testStarted, 1)
		for index, instance := range []string{"eff-a", "eff-b", "eff-c"} {
			manifest := testManifest("youtrack", instance, "2.1.0")
			observeManifest(view, manifest, testStarted, uint64(index+2))
		}
		resolution := view.Resolve("youtrack.comment")
		if resolution.LiveInstances != 3 || resolution.State != Available {
			t.Fatalf("resolution = %+v", resolution)
		}
		var top map[string]json.RawMessage
		data, _ := json.Marshal(catalog)
		requireNoError(t, json.Unmarshal(data, &top))
		for _, forbidden := range []string{"instances", "instance_count", "live_instances", "replicas"} {
			if _, present := top[forbidden]; present {
				t.Fatalf("effector wrote live count field %s", forbidden)
			}
		}
	})

	t.Run("Manifest size and reserved-target boundaries", func(t *testing.T) {
		for _, target := range []string{"proc", "store", "objects"} {
			manifest := simpleManifest(target, "eff-a", "op", ClassRead, schema(`{"type":"object"}`))
			if err := validateManifestThroughRegistration(t, manifest); !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("reserved target %s error = %v", target, err)
			}
		}
		manifest := simpleManifest("youtrack", "eff-a", "op", ClassRead, schema(`{"const":""}`))
		baseSize := 0
		{
			encoded, err := json.Marshal(manifest)
			requireNoError(t, err)
			baseSize = len(encoded)
		}
		operation := manifest.Ops["op"]
		operation.ArgsSchema = schema(`{"const":"` + strings.Repeat("x", MaxManifestBytes-baseSize) + `"}`)
		manifest.Ops["op"] = operation
		encoded, err := json.Marshal(manifest)
		requireNoError(t, err)
		if len(encoded) != MaxManifestBytes {
			t.Fatalf("boundary manifest size = %d", len(encoded))
		}
		requireNoError(t, validateManifestThroughRegistration(t, manifest))
		operation.ArgsSchema = schema(`{"const":"` + strings.Repeat("x", MaxManifestBytes-baseSize+1) + `"}`)
		manifest.Ops["op"] = operation
		if err := validateManifestThroughRegistration(t, manifest); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("oversized manifest error = %v", err)
		}
	})

	t.Run("Manifest grammar and numeric limit boundaries", func(t *testing.T) {
		for _, test := range []struct {
			name   string
			mutate func(*Manifest)
		}{
			{"replicas zero", func(m *Manifest) { m.ReplicasMax = 0 }},
			{"replicas above maximum", func(m *Manifest) { m.ReplicasMax = 65 }},
			{"secret identity key", func(m *Manifest) { m.Identity = Identity{"token": "value"} }},
			{"invalid gate state", func(m *Manifest) { m.Gates["own_user"] = "yes" }},
			{"read reconcile", func(m *Manifest) {
				op := m.Ops["get_issue"]
				op.Reconcile = &Reconcile{Grace: NewDuration(time.Second)}
				m.Ops["get_issue"] = op
			}},
			{"read repeat", func(m *Manifest) { op := m.Ops["get_issue"]; op.Limits.RepeatMax = 1; m.Ops["get_issue"] = op }},
			{"zero write grace", func(m *Manifest) { op := m.Ops["comment"]; op.Reconcile.Grace.Duration = 0; m.Ops["comment"] = op }},
			{"uncertain outcome", func(m *Manifest) { op := m.Ops["comment"]; op.Outcomes = []string{"uncertain"}; m.Ops["comment"] = op }},
			{"concurrency zero", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.Concurrency = 0; m.Ops["comment"] = op }},
			{"concurrency above maximum", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.Concurrency = 33; m.Ops["comment"] = op }},
			{"flight above maximum", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.MaxInFlight = 257; m.Ops["comment"] = op }},
			{"timeout below minimum", func(m *Manifest) {
				op := m.Ops["comment"]
				op.Limits.AttemptTimeout.Duration = time.Second - 1
				m.Ops["comment"] = op
			}},
			{"attempts above maximum", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.MaxAttempts = 21; m.Ops["comment"] = op }},
			{"defer above maximum", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.DeferMax = 6; m.Ops["comment"] = op }},
			{"lock above maximum", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.LockMax = 51; m.Ops["comment"] = op }},
			{"repeat above maximum", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.RepeatMax = 11; m.Ops["comment"] = op }},
			{"hold above maximum", func(m *Manifest) {
				op := m.Ops["comment"]
				op.Limits.HoldMax.Duration = 31 * time.Second
				m.Ops["comment"] = op
			}},
			{"hold without keys", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.RateKeys = []string{}; m.Ops["comment"] = op }},
			{"null rate keys", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.RateKeys = nil; m.Ops["comment"] = op }},
			{"rate keys without policies", func(m *Manifest) { op := m.Ops["comment"]; op.Limits.Rate = nil; m.Ops["comment"] = op }},
			{"rate policy does not cover operation key", func(m *Manifest) {
				op := m.Ops["comment"]
				op.Limits.Rate.Policies[0].KeyTemplate = "youtrack.read"
				m.Ops["comment"] = op
			}},
			{"wrong target rate key", func(m *Manifest) {
				op := m.Ops["comment"]
				op.Limits.RateKeys = []string{"grafana.read"}
				m.Ops["comment"] = op
			}},
			{"rate below minimum", func(m *Manifest) {
				op := m.Ops["comment"]
				op.Limits.Rate.Policies[0].Rate = 0.0009
				m.Ops["comment"] = op
			}},
			{"burst above maximum", func(m *Manifest) {
				op := m.Ops["comment"]
				op.Limits.Rate.Policies[0].Burst = 1001
				m.Ops["comment"] = op
			}},
			{"reserve above maximum", func(m *Manifest) {
				op := m.Ops["comment"]
				op.Limits.Rate.Policies[0].ReserveMax = 1001
				m.Ops["comment"] = op
			}},
			{"backoff cap below base", func(m *Manifest) {
				op := m.Ops["comment"]
				op.Limits.BackoffMax.Duration = op.Limits.Backoff.Duration - 1
				m.Ops["comment"] = op
			}},
		} {
			t.Run(test.name, func(t *testing.T) {
				manifest := testManifest("youtrack", "eff-a", "1.0.0")
				test.mutate(&manifest)
				if err := validateManifestThroughRegistration(t, manifest); !errors.Is(err, ErrManifestInvalid) {
					t.Fatalf("invalid manifest accepted: %v", err)
				}
			})
		}
	})

	t.Run("Restricted schema and intersection boundaries", func(t *testing.T) {
		for _, document := range []json.RawMessage{
			schema(`{"$schema":"https://json-schema.org/draft/2020-12/schema"}`),
			schema(`{"$ref":"https://example.invalid/schema.json"}`),
			schema(`{"type":"object","minLength":-1}`),
		} {
			if err := ValidateSchema(document); err == nil {
				t.Fatalf("unsupported schema accepted: %s", document)
			}
		}
		local := schema(`{"type":"object","properties":{"x":{"$ref":"#/$defs/positive"}},"$defs":{"positive":{"type":"integer","minimum":1}},"additionalProperties":false}`)
		requireNoError(t, ValidateSchema(local))
		requireNoError(t, ValidateArguments([]json.RawMessage{local}, json.RawMessage(`{"x":1}`)))
		if err := ValidateArguments([]json.RawMessage{local}, json.RawMessage(`{"x":0}`)); !errors.Is(err, ErrArgsSchema) {
			t.Fatalf("local ref validation error = %v", err)
		}
		requireNoError(t, ValidateSchema(schema(`{"$ref":"#"}`)))
		one := schema(`{"oneOf":[{"type":"object"},{"required":[]}]}`)
		if err := ValidateArguments([]json.RawMessage{one}, json.RawMessage(`{}`)); !errors.Is(err, ErrArgsSchema) {
			t.Fatal("oneOf accepted two matching branches")
		}
	})

	t.Run("Duration decoding rejects overflowing milliseconds", func(t *testing.T) {
		manifest := testManifest("youtrack", "eff-a", "1.0.0")
		encoded, err := json.Marshal(manifest)
		requireNoError(t, err)
		overflowing := bytes.ReplaceAll(encoded, []byte(`"attempt_timeout":10000`), []byte(`"attempt_timeout":8935141660703074064`))
		if bytes.Equal(encoded, overflowing) {
			t.Fatal("test fixture did not replace attempt_timeout")
		}
		if _, err := DecodeManifest(overflowing); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("overflowing duration decoded as valid: %v", err)
		}
	})

	t.Run("Schema numeric and object equality boundaries", func(t *testing.T) {
		fraction := `1.` + strings.Repeat("0", 100) + `1`
		for _, test := range []struct {
			name     string
			document json.RawMessage
			args     json.RawMessage
			valid    bool
		}{
			{name: "equal null-bearing object", document: schema(`{"const":{"a":null}}`), args: json.RawMessage(`{"a":null}`), valid: true},
			{name: "different null-bearing object", document: schema(`{"const":{"a":null}}`), args: json.RawMessage(`{"b":null}`)},
			{name: "distinct null-bearing enum members", document: schema(`{"enum":[{"a":null},{"b":null}]}`), args: json.RawMessage(`{"b":null}`), valid: true},
			{name: "huge minLength enforced", document: schema(`{"type":"object","properties":{"s":{"type":"string","minLength":9223372036854775808}},"required":["s"]}`), args: json.RawMessage(`{"s":"x"}`)},
			{name: "huge maxLength permits short string", document: schema(`{"type":"object","properties":{"s":{"type":"string","maxLength":9223372036854775808}},"required":["s"]}`), args: json.RawMessage(`{"s":"x"}`), valid: true},
			{name: "high-precision fraction is not integer", document: schema(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}`), args: json.RawMessage(`{"n":` + fraction + `}`)},
			{name: "exponent integer remains valid", document: schema(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}`), args: json.RawMessage(`{"n":1e3}`), valid: true},
			{name: "high-precision fraction exceeds maximum", document: schema(`{"type":"object","properties":{"n":{"type":"number","maximum":1}},"required":["n"]}`), args: json.RawMessage(`{"n":` + fraction + `}`)},
		} {
			t.Run(test.name, func(t *testing.T) {
				requireNoError(t, ValidateSchema(test.document))
				err := ValidateArguments([]json.RawMessage{test.document}, test.args)
				if test.valid {
					requireNoError(t, err)
				} else if !errors.Is(err, ErrArgsSchema) {
					t.Fatalf("invalid arguments accepted or wrong error: %v", err)
				}
			})
		}
	})
}
