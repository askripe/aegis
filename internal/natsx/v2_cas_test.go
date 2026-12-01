package natsx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

func TestSTR1RevisionConditionedUpdate(t *testing.T) {
	c, _, _ := openTest(t)
	ctx := context.Background()
	data := c.Data()
	key := "link.str1"
	revision, err := data.Create(ctx, key, []byte("v1"))
	if err != nil {
		t.Fatal(err)
	}
	for want := uint64(2); want <= 6; want++ {
		revision, err = data.Update(ctx, key, []byte(fmt.Sprintf("v%d", want)), revision)
		if err != nil || revision != want {
			t.Fatalf("Update to revision %d = %d, %v", want, revision, err)
		}
	}

	t.Run("concurrent_writer_keeps_revision_6", func(t *testing.T) {
		if _, err := data.Update(ctx, key, []byte("stale"), 5); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("stale Update: %v, want ErrRevision", err)
		}
		entry, err := data.Get(ctx, key)
		if err != nil || entry.Revision != 6 || string(entry.Value) != "v6" {
			t.Fatalf("after stale Update: %+v, %v; want v6 at revision 6", entry, err)
		}
	})

	t.Run("exactly_one_CAS_winner", func(t *testing.T) {
		start := make(chan struct{})
		errs := make(chan error, 2)
		for _, value := range []string{"left", "right"} {
			go func(value string) {
				<-start
				_, err := data.Update(ctx, key, []byte(value), 6)
				errs <- err
			}(value)
		}
		close(start)
		var successes, conflicts int
		for range 2 {
			err := <-errs
			switch {
			case err == nil:
				successes++
			case errors.Is(err, store.ErrRevision):
				conflicts++
			default:
				t.Fatalf("concurrent Update: %v", err)
			}
		}
		if successes != 1 || conflicts != 1 {
			t.Fatalf("successes %d conflicts %d, want one each", successes, conflicts)
		}
		entry, err := data.Get(ctx, key)
		if err != nil || entry.Revision != 7 || (string(entry.Value) != "left" && string(entry.Value) != "right") {
			t.Fatalf("after CAS race: %+v, %v", entry, err)
		}
	})

	t.Run("missing_and_cancelled", func(t *testing.T) {
		if _, err := data.Update(ctx, "link.absent", []byte("x"), 1); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("Update missing key: %v, want ErrRevision", err)
		}
		if _, err := data.Update(ctx, "link.absent-zero", []byte("x"), 0); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("Update missing key at revision zero: %v, want ErrRevision", err)
		}
		if _, err := data.Get(ctx, "link.absent-zero"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("revision-zero Update created an absent key: %v", err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := data.Update(cancelled, key, []byte("cancelled"), 7); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled Update: %v, want context.Canceled", err)
		}
		entry, err := data.Get(ctx, key)
		if err != nil || entry.Revision != 7 {
			t.Fatalf("cancelled Update changed revision: %+v, %v", entry, err)
		}
	})
}

func TestSTR2RevisionConditionedDelete(t *testing.T) {
	c, _, _ := openTest(t)
	ctx := context.Background()
	data := c.Data()
	key := "t.str2"
	r1, err := data.Create(ctx, key, []byte("armed-1"))
	if err != nil {
		t.Fatal(err)
	}
	r2, err := data.Update(ctx, key, []byte("armed-2"), r1)
	if err != nil {
		t.Fatal(err)
	}
	r3, err := data.Update(ctx, key, []byte("armed-3"), r2)
	if err != nil {
		t.Fatal(err)
	}
	r4, err := data.Update(ctx, key, []byte("armed-4"), r3)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("timer_rearmed_before_delete", func(t *testing.T) {
		if err := data.Delete(ctx, key, r3); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("stale Delete: %v, want ErrRevision", err)
		}
		entry, err := data.Get(ctx, key)
		if err != nil || entry.Revision != r4 || string(entry.Value) != "armed-4" {
			t.Fatalf("stale Delete changed timer: %+v, %v", entry, err)
		}
	})

	t.Run("current_delete_and_records_guard", func(t *testing.T) {
		if err := data.Delete(ctx, key, r4); err != nil {
			t.Fatalf("current Delete: %v", err)
		}
		if _, err := data.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("Get deleted timer: %v, want ErrNotFound", err)
		}
		recordRevision, err := c.Records().Create(ctx, "record.str2", []byte("{}"))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Records().Delete(ctx, "record.str2", recordRevision); !errors.Is(err, store.ErrDeleteNotAllowed) {
			t.Fatalf("records Delete: %v, want ErrDeleteNotAllowed", err)
		}
		if _, err := c.Records().Get(ctx, "record.str2"); err != nil {
			t.Fatalf("records guard removed value: %v", err)
		}
	})

	t.Run("invalid_and_absent_keys", func(t *testing.T) {
		if err := data.Delete(ctx, "bad key", 1); !errors.Is(err, store.ErrInvalidKey) {
			t.Fatalf("Delete invalid key: %v, want ErrInvalidKey", err)
		}
		if err := data.Delete(ctx, "t.absent-zero", 0); !errors.Is(err, store.ErrRevision) {
			t.Fatalf("Delete absent key at revision zero: %v, want ErrRevision", err)
		}
		if _, err := data.Get(ctx, "t.absent-zero"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("revision-zero Delete created a tombstone: %v", err)
		}
	})
}

func TestSTR3RevisionOnRead(t *testing.T) {
	c, _, _ := openTest(t)
	ctx := context.Background()
	data := c.Data()
	key := "link.str3"
	revision, err := data.Create(ctx, key, []byte("v1"))
	if err != nil {
		t.Fatal(err)
	}
	for want := uint64(2); want <= 9; want++ {
		revision, err = data.Update(ctx, key, []byte(fmt.Sprintf("v%d", want)), revision)
		if err != nil || revision != want {
			t.Fatalf("Update %d = %d, %v", want, revision, err)
		}
	}
	entry, err := data.Get(ctx, key)
	if err != nil || entry.Revision != 9 {
		t.Fatalf("Get = revision %d, %v; want 9", entry.Revision, err)
	}
	next, err := data.Update(ctx, key, []byte("v10"), entry.Revision)
	if err != nil || next != 10 {
		t.Fatalf("Update(read revision 9) = %d, %v; want 10", next, err)
	}
	entry, err = data.Get(ctx, key)
	if err != nil || entry.Revision != 10 || string(entry.Value) != "v10" {
		t.Fatalf("final Get = %+v, %v", entry, err)
	}
}

func TestSTR5ServerTimestampOnReadWatchAndList(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
	ctx := context.Background()
	data := c.Data()
	future := time.Now().Add(2 * time.Minute).UTC().Format(time.RFC3339Nano)
	value := []byte(fmt.Sprintf(`{"state":"open","writer_time":%q}`, future))
	before := time.Now()
	revision, err := data.Create(ctx, "link.skewed", value)
	if err != nil {
		t.Fatal(err)
	}
	after := time.Now()
	entry, err := data.Get(ctx, "link.skewed")
	if err != nil {
		t.Fatal(err)
	}
	if entry.Revision != revision || !bytes.Equal(entry.Value, value) || entry.Created.Before(before.Add(-time.Second)) || entry.Created.After(after.Add(time.Second)) {
		t.Fatalf("Get metadata = %+v, want revision %d and current server time", entry, revision)
	}
	var decoded struct {
		WriterTime time.Time `json:"writer_time"`
	}
	if err := json.Unmarshal(entry.Value, &decoded); err != nil {
		t.Fatal(err)
	}
	clock := store.NewServerClock()
	clock.Observe(entry.Created)
	if !serverAlive(clock, entry.Created, 120*time.Second) {
		t.Fatal("fresh server-timestamp heartbeat is not alive")
	}
	if serverAlive(clock, decoded.WriterTime, 120*time.Second) {
		t.Fatal("writer timestamp two minutes ahead must not drive liveness")
	}
	if c.ServerTime().Before(entry.Created) {
		t.Fatalf("server-time estimate %v precedes observed revision %v", c.ServerTime(), entry.Created)
	}

	t.Run("list_returns_revision_and_timestamp", func(t *testing.T) {
		entries := mustList(t, data, "link.")
		if len(entries) != 1 || entries[0].Key != "link.skewed" || entries[0].Revision != revision || !entries[0].Created.Equal(entry.Created) {
			t.Fatalf("List = %+v, want one entry with Get metadata", entries)
		}
		if empty := mustList(t, data, "member.absent."); len(empty) != 0 {
			t.Fatalf("empty List = %+v", empty)
		}
	})

	t.Run("watch_initial_and_update_metadata", func(t *testing.T) {
		watch, err := store.StartWatch(ctx, data, "link.skewed")
		if err != nil {
			t.Fatal(err)
		}
		defer watch.Stop()
		readWatch := func() *store.Entry {
			t.Helper()
			select {
			case event, ok := <-watch.Updates():
				if !ok {
					t.Fatal("watch closed")
				}
				return event
			case <-time.After(5 * time.Second):
				t.Fatal("watch event timeout")
				return nil
			}
		}
		initial := readWatch()
		if initial == nil || initial.Revision != revision || !initial.Created.Equal(entry.Created) {
			t.Fatalf("initial watch = %+v", initial)
		}
		if marker := readWatch(); marker != nil {
			t.Fatalf("initial sync marker = %+v, want nil", marker)
		}
		next, err := data.Update(ctx, "link.skewed", []byte(`{"state":"open","writer_time":"ignored"}`), revision)
		if err != nil {
			t.Fatal(err)
		}
		updated := readWatch()
		if updated == nil || updated.Revision != next || updated.Created.Before(entry.Created) || updated.Operation != store.OperationPut {
			t.Fatalf("updated watch = %+v, want revision %d server timestamp", updated, next)
		}
		if empty := mustList(t, data, "link.none"); len(empty) != 0 {
			t.Fatalf("List after watch = %+v", empty)
		}
	})
}

func TestSTR6RevisionConditionedWritesOnDataBucket(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
	ctx := context.Background()
	data := c.Data()
	for _, key := range []string{"link.race", "tkr.race.4868", "ticket.DEMO-12"} {
		t.Run(key, func(t *testing.T) {
			revision, err := data.Create(ctx, key, []byte("initial"))
			if err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			results := make(chan error, 2)
			for _, value := range []string{"one", "two"} {
				go func(value string) {
					<-start
					_, err := data.Update(ctx, key, []byte(value), revision)
					results <- err
				}(value)
			}
			close(start)
			var succeeded atomic.Int32
			var conflicted atomic.Int32
			var wg sync.WaitGroup
			wg.Add(2)
			for range 2 {
				go func() {
					defer wg.Done()
					err := <-results
					switch {
					case err == nil:
						succeeded.Add(1)
					case errors.Is(err, store.ErrRevision):
						conflicted.Add(1)
					default:
						t.Errorf("Update race: %v", err)
					}
				}()
			}
			wg.Wait()
			if succeeded.Load() != 1 || conflicted.Load() != 1 {
				t.Fatalf("success %d conflict %d, want one each", succeeded.Load(), conflicted.Load())
			}
			entry, err := data.Get(ctx, key)
			if err != nil || entry.Revision <= revision || (string(entry.Value) != "one" && string(entry.Value) != "two") {
				t.Fatalf("race result = %+v, %v", entry, err)
			}
		})
	}

	t.Run("unconditional_and_membership_overwrites_refused", func(t *testing.T) {
		if _, err := data.Put(ctx, "link.race", []byte("unsafe")); !errors.Is(err, store.ErrCASRequired) {
			t.Fatalf("Put link: %v, want ErrCASRequired", err)
		}
		member := "member.race.4711.record.0"
		revision, err := data.Create(ctx, member, []byte("member"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := data.Create(ctx, member, []byte("replay")); !errors.Is(err, store.ErrExists) {
			t.Fatalf("membership replay: %v, want ErrExists", err)
		}
		if _, err := data.Update(ctx, member, []byte("overwrite"), revision); !errors.Is(err, store.ErrCreateOnly) {
			t.Fatalf("membership Update: %v, want ErrCreateOnly", err)
		}
		if _, err := data.Put(ctx, member, []byte("overwrite")); !errors.Is(err, store.ErrCreateOnly) {
			t.Fatalf("membership Put: %v, want ErrCreateOnly", err)
		}
		entry, err := data.Get(ctx, member)
		if err != nil || entry.Revision != revision || string(entry.Value) != "member" {
			t.Fatalf("membership changed: %+v, %v", entry, err)
		}
	})
}

// serverAlive is the liveness comparison the registry view applies on the
// server-time estimate (registry.View.entryLive): a revision written at
// written is alive while its age is within ttl.
func serverAlive(clock *store.ServerClock, written time.Time, ttl time.Duration) bool {
	age := clock.Now().Sub(written)
	return !written.IsZero() && ttl > 0 && age >= 0 && age < ttl
}
