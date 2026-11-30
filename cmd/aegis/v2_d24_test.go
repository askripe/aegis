package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

type hookedDelivery struct{ at, source string }

func (d hookedDelivery) HookAt() string     { return d.at }
func (d hookedDelivery) HookSource() string { return d.source }

// TestOBS9_D24_HookSourceContextAndEffectorPublisher checks that an effector
// delivery's Aegis-Hook-Source is marked on the handling context and carried
// by everything the effector publishes for it, like Aegis-Hook-At (D-24).
func TestOBS9_D24_HookSourceContextAndEffectorPublisher(t *testing.T) {
	if hookSourceFromContext(context.Background()) != "" {
		t.Fatal("an unmarked context carries no hook source")
	}
	if ctx := contextWithHookSource(context.Background(), ""); hookSourceFromContext(ctx) != "" {
		t.Fatal("an empty hook source must not mark the context")
	}
	if headers := hookHeadersFromContext(context.Background()); headers != nil {
		t.Fatalf("headers outside a hook path = %v", headers)
	}
	if headers := hookHeadersFromContext(contextWithHookSource(context.Background(), "youtrack")); len(headers) != 1 || headers[natsx.HookSourceHeader] != "youtrack" {
		t.Fatalf("source-only headers = %v", headers)
	}
	plain := contextWithDeliveryHook(context.Background(), struct{}{})
	if hookAtFromContext(plain) != "" || hookSourceFromContext(plain) != "" {
		t.Fatal("a delivery without hook headers marked the context")
	}
	ctx := contextWithDeliveryHook(context.Background(), hookedDelivery{at: "1800000000000", source: "alertmanager"})
	if hookAtFromContext(ctx) != "1800000000000" || hookSourceFromContext(ctx) != "alertmanager" {
		t.Fatalf("delivery context = %q %q", hookAtFromContext(ctx), hookSourceFromContext(ctx))
	}

	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	publisher := busEffectorPublisher{publisher: conn.BusV2()}
	stream, err := conn.JetStream().Stream(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	for _, subject := range []string{"aegis.res.hooksource", "aegis.wait.hooksource"} {
		if _, err := publisher.Publish(ctx, subject, subject+":1", []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
		message, err := stream.GetLastMsgForSubject(context.Background(), subject)
		if err != nil {
			t.Fatal(err)
		}
		if message.Header.Get(natsx.HookSourceHeader) != "alertmanager" || message.Header.Get(natsx.HookAtHeader) != "1800000000000" {
			t.Fatalf("%s headers = %v", subject, message.Header)
		}
	}
	if _, err := publisher.Publish(context.Background(), "aegis.res.hooksource", "res:plain", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	message, err := stream.GetLastMsgForSubject(context.Background(), "aegis.res.hooksource")
	if err != nil {
		t.Fatal(err)
	}
	if message.Header.Get(natsx.HookSourceHeader) != "" {
		t.Fatalf("a publication outside a hook path carried %v", message.Header)
	}
}

// TestOBS9_D24_EffectorFinalResultObservesHookFinal checks that the one final
// result an effector publishes observes aegis_hook_final_seconds once with
// the carried source and the unit <target>.<op>, and that a duplicate
// publication, a waiting signal or a result outside a hook path does not.
func TestOBS9_D24_EffectorFinalResultObservesHookFinal(t *testing.T) {
	registry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "effector", Version: buildVersion}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.AllowOperation("youtrack", "comment"); err != nil {
		t.Fatal(err)
	}
	role := registry.Role("effector")
	hookAt := time.Now().Add(-90 * time.Second).UnixMilli()
	ctx := contextWithDeliveryHook(context.Background(), hookedDelivery{at: itoa(hookAt), source: "youtrack"})
	ctx = metrics.WithOperation(ctx, "youtrack", "comment", time.Now())

	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	publisher := busEffectorPublisher{publisher: conn.BusV2(), metrics: role}
	result := []byte(`{"kind":"result","target":"youtrack","op":"comment","status":"ok"}`)
	for _, publication := range []struct {
		ctx     context.Context
		subject string
		msgID   string
		data    []byte
	}{
		{ctx, "aegis.res.link", "res:c1", result},
		{ctx, "aegis.res.link", "res:c1", result},
		{ctx, "aegis.wait.link", "wait:c1:1", []byte(`{"kind":"waiting","target":"youtrack","op":"comment"}`)},
		{metrics.WithOperation(context.Background(), "youtrack", "comment", time.Now()), "aegis.res.link", "res:c2", result},
	} {
		if _, err := publisher.Publish(publication.ctx, publication.subject, publication.msgID, publication.data); err != nil {
			t.Fatal(err)
		}
	}
	handler, err := metrics.NewAdminHandler(metrics.AdminOptions{Registry: registry, Ready: func() bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recorder.Body.String()
	if got, ok := seriesValue(body, `aegis_hook_final_seconds_count{source="youtrack",unit="youtrack.comment"}`); !ok || got != 1 {
		t.Fatalf("hook final count = %v (present %v), want 1\n%s", got, ok, body)
	}
	if got, ok := seriesValue(body, `aegis_hook_final_seconds_bucket{source="youtrack",unit="youtrack.comment",le="120"}`); !ok || got != 1 {
		t.Fatalf("90 s must fall in the 120 s bucket: %v (present %v)\n%s", got, ok, body)
	}
	if got, ok := seriesValue(body, `aegis_hook_final_seconds_bucket{source="youtrack",unit="youtrack.comment",le="60"}`); !ok || got != 0 {
		t.Fatalf("90 s must not fall in the 60 s bucket: %v (present %v)\n%s", got, ok, body)
	}
	if got, ok := seriesValue(body, `aegis_commands_executed_total{op="comment",target="youtrack"}`); !ok || got != 2 {
		t.Fatalf("executed commands = %v (present %v), want 2", got, ok)
	}
}

func itoa(value int64) string { return strconv.FormatInt(value, 10) }

func putRecord(t *testing.T, proc store.Store, key, value string) {
	t.Helper()
	if _, err := proc.Create(context.Background(), key, []byte(value)); err == nil {
		return
	} else if !errors.Is(err, store.ErrExists) {
		t.Fatal(err)
	}
	entry, err := proc.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proc.Update(context.Background(), key, []byte(value), entry.Revision); err != nil {
		t.Fatal(err)
	}
}

// TestOBS12_D24_WaitingSlotsScannedFromProcOnTwoHosts checks that
// aegis_waiting_slots{type} equals the armed slots holding a waiting signal
// in the process records the runtime writes: default-location records in
// aegis_proc and the declared data-bucket locations tkr.<link>.<episode> of
// ticket and link.<key> of link (STR-7). Two hosts report the same value
// because each scans the shared buckets during its 15 s info cache refresh
// (RLM-8, D-24).
func TestOBS12_D24_WaitingSlotsScannedFromProcOnTwoHosts(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	first, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	proc, err := first.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	data, err := first.Store(store.KindData)
	if err != nil {
		t.Fatal(err)
	}
	waiting := `{"seq":1,"reason":"local_limit","expected_start":"2026-11-24T10:00:09.000Z"}`
	putRecord(t, proc, "proc.enrich.p3", `{"type":"enrich","status":"running","slots":{"render":{"status":"armed","gen":1,"waiting":`+waiting+`}}}`)
	putRecord(t, proc, "proc.link.broken", `not json`)
	// A link record at its declared location link.<key>: two armed slots wait,
	// one completed slot and one empty waiting map do not count.
	putRecord(t, data, "link.sre-1", `{"type":"link","status":"running","slots":{"a":{"status":"armed","gen":1,"waiting":`+waiting+`},"b":{"status":"armed","gen":1},"c":{"status":"armed","gen":2,"waiting":`+waiting+`}}}`)
	putRecord(t, data, "link.sre-2", `{"type":"link","status":"running","slots":{"a":{"status":"completed","gen":1,"waiting":`+waiting+`}}}`)
	putRecord(t, data, "link.sre-3", `{"type":"link","status":"running","slots":{"a":{"status":"armed","gen":1,"waiting":{}}}}`)
	// A ticket record at its declared location tkr.<link>.<episode>; the type
	// member is what the runtime writes, and the key alone also names it.
	putRecord(t, data, "tkr.sre-1.0", `{"type":"ticket","status":"running","slots":{"x":{"status":"armed","gen":1,"waiting":`+waiting+`}}}`)
	putRecord(t, data, "tkr.sre-2.0", `{"status":"running","slots":{"y":{"status":"armed","gen":1,"waiting":`+waiting+`}}}`)

	want := map[string]int64{"link": 2, "enrich": 1, "ticket": 2, "closure": 0}
	for name, conn := range map[string]*natsx.Conn{"first": first, "second": second} {
		hostProc, err := conn.Store(store.KindProc)
		if err != nil {
			t.Fatal(err)
		}
		provider := &infoProvider{}
		provider.add(infoSource{kind: "host", conn: conn, stream: "AEGIS", proc: hostProc,
			types: func() []string { return []string{"link", "enrich", "ticket", "closure"} }})
		// A second source naming aegis_proc (a combined process) does not
		// count the slots twice.
		provider.add(infoSource{kind: "host", conn: conn, stream: "AEGIS", proc: hostProc})
		snapshot, err := provider.snapshot(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]int64{}
		for _, info := range snapshot.WaitingSlots {
			got[info.Type] = info.Slots
		}
		if len(got) != len(want) {
			t.Fatalf("%s host waiting slots = %v, want %v", name, got, want)
		}
		for processType, slots := range want {
			if got[processType] != slots {
				t.Fatalf("%s host waiting slots = %v, want %v", name, got, want)
			}
		}
		registry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "host", Version: buildVersion}}})
		if err != nil {
			t.Fatal(err)
		}
		cache, err := metrics.NewInfoCache(registry, provider.snapshot, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		handler, err := metrics.NewAdminHandler(metrics.AdminOptions{Registry: registry, Ready: func() bool { return true }})
		if err != nil {
			t.Fatal(err)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		for series, value := range map[string]float64{
			`aegis_waiting_slots{type="link"}`:    2,
			`aegis_waiting_slots{type="enrich"}`:  1,
			`aegis_waiting_slots{type="ticket"}`:  2,
			`aegis_waiting_slots{type="closure"}`: 0,
		} {
			if got, ok := seriesValue(recorder.Body.String(), series); !ok || got != value {
				t.Fatalf("%s host %s = %v (present %v), want %v\n%s", name, series, got, ok, value, recorder.Body.String())
			}
		}
	}

	// A slot that stops waiting (its result arrived) leaves the gauge on the
	// next refresh of either host.
	putRecord(t, proc, "proc.enrich.p3", `{"type":"enrich","status":"completed","slots":{"render":{"status":"completed","gen":1}}}`)
	counts, err := waitingSlots(context.Background(), proc, data, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range counts {
		if info.Type == "enrich" {
			t.Fatalf("an unloaded type with no waiting slot is not reported: %+v", counts)
		}
	}
}

type unlistableStore struct{ store.Store }

func TestOBS12_D24_WaitingSlotsNeedAListableStore(t *testing.T) {
	if _, err := waitingSlots(context.Background(), unlistableStore{}, nil, nil); err == nil {
		t.Fatal("a store that cannot be listed must fail the refresh")
	}
	if got := recordKeyType("proc.link.p1"); got != "link" {
		t.Fatalf("type of proc.link.p1 = %q", got)
	}
	for key, want := range map[string]string{"tkr.sre-1.0": "ticket", "link.sre-1": "link"} {
		if got := recordKeyType(key); got != want {
			t.Fatalf("type of %s = %q, want %q", key, got, want)
		}
	}
	for _, key := range []string{"other.link.p1", "proc.link", "proc."} {
		if got := recordKeyType(key); got != "" {
			t.Fatalf("type of %s = %q, want none", key, got)
		}
	}
	failing := failingListStore{err: errors.New("list failed")}
	if _, err := waitingSlots(context.Background(), failing, nil, nil); err == nil {
		t.Fatal("a failing list must fail the refresh")
	}
	// A proc bucket that lists cleanly but a data bucket that cannot be listed
	// fails the refresh the same way.
	unlistableData := unlistableStore{Store: failingListStore{err: errors.New("list failed")}}
	if _, err := waitingSlots(context.Background(), failingListStore{}, unlistableData, nil); err == nil {
		t.Fatal("a data store that cannot be listed must fail the refresh")
	}
}

type failingListStore struct {
	store.Store
	err error
}

func (s failingListStore) List(context.Context, string) ([]store.Entry, error) { return nil, s.err }
