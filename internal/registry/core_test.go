package registry

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

type createConflictInfoErrorObjects struct {
	infoCalls int
	createErr error
}

func (s *createConflictInfoErrorObjects) Info(context.Context, string) (ObjectInfo, error) {
	s.infoCalls++
	if s.infoCalls == 1 {
		return ObjectInfo{}, ErrObjectNotFound
	}
	return ObjectInfo{}, s.createErr
}

func (s *createConflictInfoErrorObjects) Read(context.Context, string) (ObjectInfo, []byte, error) {
	return ObjectInfo{}, nil, ErrObjectNotFound
}

func (s *createConflictInfoErrorObjects) Create(context.Context, string, []byte, map[string]string) (ObjectInfo, error) {
	return ObjectInfo{}, store.ErrExists
}

func TestREG14BuiltInCoreTargets(t *testing.T) {
	t.Run("Reconciliation lists links", func(t *testing.T) {
		data := newMemoryStore()
		for index := 0; index < 1200; index++ {
			_, err := data.Create(context.Background(), fmt.Sprintf("link.%04d", index), json.RawMessage(fmt.Sprintf(`{"n":%d}`, index)))
			requireNoError(t, err)
		}
		core := Core{Buckets: map[string]store.Store{"data": data}}
		args := json.RawMessage(`{"bucket_alias":"data","prefix":"link.","cursor":null,"limit":500}`)
		var pages []ScanOutput
		for {
			page, err := core.Scan(context.Background(), args)
			requireNoError(t, err)
			if page.Outcome != "page" {
				t.Fatalf("scan outcome = %s", page.Outcome)
			}
			pages = append(pages, page)
			if page.NextCursor == nil {
				break
			}
			args = json.RawMessage(fmt.Sprintf(`{"bucket_alias":"data","prefix":"link.","cursor":%q,"limit":500}`, *page.NextCursor))
			if len(pages) > 3 {
				t.Fatal("scan cursor did not terminate")
			}
		}
		if len(pages) != 3 || len(pages[0].Items) != 500 || len(pages[1].Items) != 500 || len(pages[2].Items) != 200 || pages[2].NextCursor != nil {
			t.Fatalf("page sizes = %d, %d, %d", len(pages[0].Items), len(pages[1].Items), len(pages[2].Items))
		}
		if pages[0].Items[0].Key != "link.0000" || pages[0].Items[499].Key != "link.0499" || pages[1].Items[0].Key != "link.0500" || pages[2].Items[199].Key != "link.1199" {
			t.Fatal("scan pages are not in ascending byte order without duplicates")
		}
		badCursor := fmt.Sprintf(`{"bucket_alias":"data","prefix":"ticket.","cursor":%q,"limit":500}`, *pages[0].NextCursor)
		_, err := core.Scan(context.Background(), json.RawMessage(badCursor))
		requireCallError(t, err, "invalid", "args_schema")
	})

	t.Run("Raw bucket name refused", func(t *testing.T) {
		data := newMemoryStore()
		raw := newMemoryStore()
		core := Core{Buckets: map[string]store.Store{"data": data, "aegis_registry": raw}}
		_, err := core.Get(context.Background(), json.RawMessage(`{"bucket_alias":"aegis_registry","key":"eff.youtrack.a"}`))
		requireCallError(t, err, "invalid", "args_schema")
		if data.gets != 0 || raw.gets != 0 {
			t.Fatal("invalid alias reached a bucket read")
		}
		// The synthetic args_schema result of a committed store.get with the raw
		// bucket alias is asserted on the effect runtime (REG-9, REG-14).
	})

	t.Run("Reconciliation report stored without ttl", func(t *testing.T) {
		objects := newMemoryObjects()
		core := Core{Objects: objects, Now: func() time.Time { return testStarted }}
		const reportPrefix = "reconcile/fc92e7cb6f0b559002bf9e903b95cd1c18d9bf19c325556d2e41da1e0c2ed148"
		const reportName = reportPrefix + ".json"
		args := json.RawMessage(`{"name":"` + reportName + `","content":{"run":"all:req-1","ok":true}}`)
		output, err := core.PutObject(context.Background(), "reconcile", args)
		requireNoError(t, err)
		const name = "reconcile/" + reportName
		if output.Outcome != "stored" || output.Ref.Name != name || output.Ref.Bucket != BlobBucket {
			t.Fatalf("object output = %+v", output)
		}
		info, content, err := objects.Read(context.Background(), name)
		requireNoError(t, err)
		if string(content) != `{"run":"all:req-1","ok":true}` || info.Metadata["expires_at"] != testStarted.Add(DefaultObjectTTL).Format("2006-01-02T15:04:05.000Z") {
			t.Fatalf("stored object = %s metadata=%+v", content, info.Metadata)
		}
		_, err = core.PutObject(context.Background(), "reconcile", args)
		requireNoError(t, err)
		if objects.createCount() != 1 {
			t.Fatalf("same name/content caused %d writes", objects.createCount())
		}
		_, err = core.PutObject(context.Background(), "reconcile", json.RawMessage(`{"name":"`+reportName+`","content":{"changed":true}}`))
		requireCallError(t, err, "precondition", "name_conflict")
		const repairsName = reportPrefix + ".repairs.json"
		repairs, err := core.PutObject(context.Background(), "reconcile", json.RawMessage(`{"name":"`+repairsName+`","content":{"run":"all:req-1","repairs":[]}}`))
		requireNoError(t, err)
		if repairs.Ref.Name != "reconcile/"+repairsName || repairs.Outcome != "stored" {
			t.Fatalf("repairs object output = %+v", repairs)
		}
		copyOutput, err := core.PutObject(context.Background(), "reconcile", json.RawMessage(`{"name":"copy.json","content_ref":"`+name+`"}`))
		requireNoError(t, err)
		if copyOutput.Ref.SHA256 != output.Ref.SHA256 || copyOutput.Ref.Name != "reconcile/copy.json" {
			t.Fatalf("copied ref = %+v", copyOutput.Ref)
		}
	})

	t.Run("Core targets are not blocked at load", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		for _, manifest := range CoreManifests("host-a", "2.1.0", testStarted) {
			observeManifest(view, manifest, testStarted, 1)
		}
		controller := NewLoadController(view, LoadHooks{})
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "reconcile", Targets: []string{"store.get", "objects.put"}}))
		if !controller.Running("reconcile") || len(controller.Blocked()) != 0 {
			t.Fatalf("core targets blocked: %+v", controller.Blocked())
		}
	})

	t.Run("Core registration", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		agent, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		requireNoError(t, agent.RegisterCore(context.Background(), "host-a", "2.1.0", testStarted))
		for _, key := range []string{"eff.store.host-a", "eff.objects.host-a"} {
			if _, err := registryStore.Get(context.Background(), key); err != nil {
				t.Fatalf("missing core heartbeat %s: %v", key, err)
			}
		}
		for _, key := range []string{"manifest.store", "manifest.objects"} {
			if _, err := catalogStore.Get(context.Background(), key); err != nil {
				t.Fatalf("missing core catalog %s: %v", key, err)
			}
		}
		requireNoError(t, agent.Close(context.Background()))
	})

	t.Run("JSON and binary values, page and object boundaries", func(t *testing.T) {
		data := newMemoryStore()
		proc := newMemoryStore()
		_, err := data.Create(context.Background(), "link.binary", []byte("not-json"))
		requireNoError(t, err)
		for index := 0; index < 101; index++ {
			_, err := proc.Create(context.Background(), fmt.Sprintf("proc.%03d", index), json.RawMessage(`{"ok":true}`))
			requireNoError(t, err)
		}
		core := Core{Buckets: map[string]store.Store{"data": data, "proc": proc}, Objects: newMemoryObjects()}
		found, err := core.Get(context.Background(), json.RawMessage(`{"bucket_alias":"data","key":"link.binary"}`))
		requireNoError(t, err)
		var binary struct {
			B64 string `json:"b64"`
		}
		requireNoError(t, json.Unmarshal(found.Value, &binary))
		if base64.StdEncoding.EncodeToString([]byte("not-json")) != binary.B64 {
			t.Fatalf("binary value = %s", found.Value)
		}
		absent, err := core.Get(context.Background(), json.RawMessage(`{"bucket_alias":"data","key":"link.absent"}`))
		requireNoError(t, err)
		if absent.Outcome != "absent" {
			t.Fatalf("absent outcome = %+v", absent)
		}
		for _, args := range []string{
			`{"bucket_alias":"data","prefix":"","limit":100}`,
			`{"bucket_alias":"data","prefix":"link.","limit":0}`,
			`{"bucket_alias":"data","prefix":"link.","limit":501}`,
		} {
			_, err := core.Scan(context.Background(), json.RawMessage(args))
			requireCallError(t, err, "invalid", "args_schema")
		}
		firstProcPage, err := core.Scan(context.Background(), json.RawMessage(`{"bucket_alias":"proc","prefix":""}`))
		requireNoError(t, err)
		if len(firstProcPage.Items) != 100 || firstProcPage.NextCursor == nil {
			t.Fatalf("default proc page = %d items cursor=%v", len(firstProcPage.Items), firstProcPage.NextCursor)
		}
		secondProcArgs := json.RawMessage(fmt.Sprintf(`{"bucket_alias":"proc","prefix":"","cursor":%q}`, *firstProcPage.NextCursor))
		secondProcPage, err := core.Scan(context.Background(), secondProcArgs)
		requireNoError(t, err)
		if len(secondProcPage.Items) != 1 || secondProcPage.NextCursor != nil {
			t.Fatalf("last proc page = %d items cursor=%v", len(secondProcPage.Items), secondProcPage.NextCursor)
		}
		large := strings.Repeat("x", MaxInlineBytes)
		largeArgs, _ := json.Marshal(map[string]any{"name": "large.txt", "content": large})
		_, err = core.PutObject(context.Background(), "caller", largeArgs)
		requireNoError(t, err)
		tooLargeArgs, _ := json.Marshal(map[string]any{"name": "too-large.txt", "content": large + "x"})
		_, err = core.PutObject(context.Background(), "caller", tooLargeArgs)
		requireCallError(t, err, "invalid", "args_schema")
		for _, ttl := range []string{"59m", "168h0m1s"} {
			args, _ := json.Marshal(map[string]any{"name": "ttl-invalid-" + ttl, "content": "x", "ttl": ttl})
			_, err = core.PutObject(context.Background(), "caller", args)
			requireCallError(t, err, "invalid", "args_schema")
		}
		for _, args := range []json.RawMessage{
			json.RawMessage(`{"name":"ttl-one-hour","content":"x","ttl":"1h"}`),
			json.RawMessage(`{"name":"ttl-seven-days","content":"x","ttl":604800000}`),
		} {
			_, err = core.PutObject(context.Background(), "caller", args)
			requireNoError(t, err)
		}
	})

	t.Run("Object name boundaries", func(t *testing.T) {
		for _, valid := range []string{"reconcile/r-1.json", "0start", "a/b-c_d.e", "a/...", "a/...."} {
			if !validObjectName(valid, 128) {
				t.Fatalf("valid object name rejected: %q", valid)
			}
			args, err := json.Marshal(map[string]any{"name": valid, "content": "x"})
			requireNoError(t, err)
			requireNoError(t, ValidateArguments([]json.RawMessage{objectsPutArgsSchema}, args))
		}
		for _, invalid := range []string{"", "/root", "Upper", "trailing/", "a//b", "a/./b", "a/../b", "../secret", strings.Repeat("a", 129)} {
			if validObjectName(invalid, 128) {
				t.Fatalf("invalid object name accepted: %q", invalid)
			}
		}
		for _, args := range []json.RawMessage{
			json.RawMessage(`{"name":"null-ttl","content":"x","ttl":null}`),
			json.RawMessage(`{"name":"a/./b","content":"x"}`),
			json.RawMessage(`{"name":"a/../b","content":"x"}`),
		} {
			if err := ValidateArguments([]json.RawMessage{objectsPutArgsSchema}, args); !errors.Is(err, ErrArgsSchema) {
				t.Fatalf("invalid object arguments accepted: %s: %v", args, err)
			}
		}
	})

	t.Run("Concurrent same-content puts write once", func(t *testing.T) {
		objects := newMemoryObjects()
		cores := []*Core{{Objects: objects, Now: func() time.Time { return testStarted }}, {Objects: objects, Now: func() time.Time { return testStarted }}}
		start := make(chan struct{})
		errs := make(chan error, 16)
		var wg sync.WaitGroup
		for index := 0; index < 16; index++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := cores[index%2].PutObject(context.Background(), "caller", json.RawMessage(`{"name":"shared.json","content":{"same":true}}`))
				errs <- err
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			requireNoError(t, err)
		}
		if objects.createCount() != 1 {
			t.Fatalf("concurrent identical puts caused %d writes", objects.createCount())
		}
	})

	t.Run("Concurrent conflicting puts have one winner", func(t *testing.T) {
		objects := newMemoryObjects()
		core := Core{Objects: objects, Now: func() time.Time { return testStarted }}
		start := make(chan struct{})
		results := make(chan error, 8)
		var wg sync.WaitGroup
		for index := 0; index < 8; index++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				args := json.RawMessage(fmt.Sprintf(`{"name":"conflict.txt","content":"content-%d"}`, index))
				_, err := core.PutObject(context.Background(), "caller", args)
				results <- err
			}()
		}
		close(start)
		wg.Wait()
		close(results)
		successes, conflicts := 0, 0
		for err := range results {
			if err == nil {
				successes++
				continue
			}
			var callErr *CallError
			if errors.As(err, &callErr) && callErr.Code == "name_conflict" {
				conflicts++
			} else {
				t.Fatalf("unexpected conflict error: %v", err)
			}
		}
		if successes != 1 || conflicts != 7 || objects.createCount() != 1 {
			t.Fatalf("success=%d conflicts=%d writes=%d", successes, conflicts, objects.createCount())
		}
	})

	t.Run("Create race preserves metadata read failure", func(t *testing.T) {
		readErr := errors.New("loopback object info unavailable")
		objects := &createConflictInfoErrorObjects{createErr: readErr}
		core := Core{Objects: objects, Now: func() time.Time { return testStarted }}
		_, err := core.PutObject(context.Background(), "caller", json.RawMessage(`{"name":"race.json","content":"x"}`))
		if !errors.Is(err, readErr) {
			t.Fatalf("create-race info failure = %v, want the storage error", err)
		}
		var callErr *CallError
		if errors.As(err, &callErr) && callErr.Code == "name_conflict" {
			t.Fatalf("unverified winner was misreported as name_conflict: %v", err)
		}
		if objects.infoCalls != 2 {
			t.Fatalf("winner metadata reads = %d, want 2 total including initial miss", objects.infoCalls)
		}
	})

	t.Run("Second host registers against existing core catalogs", func(t *testing.T) {
		registryStore, catalogStore := newMemoryStore(), newMemoryStore()
		first, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		second, err := NewAgent(registryStore, catalogStore, testConfig(newTestClock(testStarted)))
		requireNoError(t, err)
		t.Cleanup(func() {
			requireNoError(t, first.Close(context.Background()))
			requireNoError(t, second.Close(context.Background()))
		})
		requireNoError(t, first.RegisterCore(context.Background(), "host-a", "2.1.0", testStarted))
		requireNoError(t, second.RegisterCore(context.Background(), "host-b", "2.1.0", testStarted))
		for _, key := range []string{"eff.store.host-a", "eff.store.host-b", "eff.objects.host-a", "eff.objects.host-b"} {
			if _, err := registryStore.Get(context.Background(), key); err != nil {
				t.Fatalf("second host did not register %s: %v", key, err)
			}
		}
	})

	t.Run("Core catalogs resolve after every host stops", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		for _, manifest := range CoreManifests("host-a", "2.1.0", testStarted) {
			observeCatalogManifest(view, manifest, testStarted, 1)
		}
		for _, target := range []string{"store.get", "store.scan", "objects.put"} {
			resolution := view.Resolve(target)
			if resolution.State != Unavailable || resolution.LiveInstances != 0 {
				t.Fatalf("catalog-only core resolution %s = %+v", target, resolution)
			}
		}
		if got := view.Resolve("store.scan"); got.Class != ClassRead {
			t.Fatalf("core catalog class = %s", got.Class)
		}
		if got := view.Resolve("objects.put"); got.Class != ClassWriteIdempotent {
			t.Fatalf("object catalog class = %s", got.Class)
		}
		if _, known := view.CatalogManifest("store"); !known {
			t.Fatal("core catalog manifest could not be decoded")
		}
		snapshot := view.Snapshot(nil)
		for _, target := range []string{"store.get", "store.scan", "objects.put"} {
			if _, present := snapshot.Targets[target]; !present {
				t.Fatalf("catalog-only core target %s is absent from inspection", target)
			}
		}
	})
}
