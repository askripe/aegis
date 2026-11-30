package host

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func openIntegrationHost(t *testing.T, url string, replicas int) *natsx.Conn {
	t.Helper()
	conn, err := natsx.OpenRole(context.Background(), natsx.Config{
		URL: url, User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records",
		Replicas: replicas, DuplicateWindow: 10 * time.Minute, Logger: slog.New(slog.DiscardHandler),
	}, natsx.RoleHost)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return conn
}

func TestHST2SharedConsumers(t *testing.T) {
	t.Run("two_hosts_same_pid_commit_one_wins_the_cas", func(t *testing.T) {
		server := testnats.Start(t)
		first := openIntegrationHost(t, server.URL(), 1)
		second := openIntegrationHost(t, server.URL(), 1)
		ctx := context.Background()
		key := "link.hst2"
		if _, err := first.Data().Create(ctx, key, []byte(`{"state":"open","episode":"7"}`)); err != nil {
			t.Fatal(err)
		}
		for revision := 1; revision < 7; revision++ {
			if _, err := first.Data().Update(ctx, key, []byte(fmt.Sprintf(`{"state":"open","episode":"7","revision":%d}`, revision+1)), uint64(revision)); err != nil {
				t.Fatal(err)
			}
		}
		start := make(chan struct{})
		results := make(chan error, 2)
		commit := func(data store.Store, marker string) {
			<-start
			_, err := data.Update(ctx, key, []byte(`{"state":"open","episode":"7","writer":"`+marker+`"}`), 7)
			results <- err
		}
		go commit(first.Data(), "a")
		go commit(second.Data(), "b")
		close(start)
		successes := 0
		var loser error
		for range 2 {
			err := <-results
			if err == nil {
				successes++
			} else {
				loser = err
			}
		}
		if successes != 1 || !errors.Is(loser, store.ErrRevision) {
			t.Fatalf("successes=%d losing CAS error = %v, want one success and ErrRevision", successes, loser)
		}
		entry, err := second.Data().Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if entry.Revision != 8 {
			t.Fatalf("winner revision = %d, want 8", entry.Revision)
		}
		// The loser's re-evaluation (re-reading revision 8 and re-applying its
		// event through the engine) is asserted by
		// internal/effectrt.TestEFR07CompareAndSetCommit on two real engines
		// over one record; this subtest pins only the shared-store CAS
		// behavior itself.
	})

	t.Run("host_dies_holding_delivery_then_peer_applies_once", func(t *testing.T) {
		server := testnats.Start(t)
		first := openIntegrationHost(t, server.URL(), 1)
		second := openIntegrationHost(t, server.URL(), 1)
		spec := bus.ConsumerSpec{Name: "proc-redelivery", Subject: "aegis.test.redelivery", AckWait: 100 * time.Millisecond, MaxDeliver: 20, MaxAckPending: 1}
		fetched := make(chan struct{})
		release := make(chan struct{})
		firstCtx := context.Background()
		if err := first.Bus().Consume(firstCtx, spec, func(context.Context, bus.Message) error {
			close(fetched)
			<-release
			return errors.New("host died before acknowledgement")
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := second.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: spec.Subject, MsgID: "hst2-redelivery", Data: []byte(`{"event":"once"}`)}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-fetched:
		case <-time.After(3 * time.Second):
			t.Fatal("first host did not fetch")
		}
		closed := make(chan struct{})
		go func() { first.Close(); close(closed) }()
		var applied atomic.Int64
		if err := second.Bus().Consume(context.Background(), spec, func(context.Context, bus.Message) error {
			applied.Add(1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		close(release)
		waitCondition(t, 5*time.Second, func() bool { return applied.Load() == 1 }, "event was not redelivered to host B")
		<-closed
		time.Sleep(150 * time.Millisecond)
		if got := applied.Load(); got != 1 {
			t.Fatalf("event applied %d times, want once", got)
		}
	})
}

func TestHST7ScaleFromTwoToFourHosts(t *testing.T) {
	cluster := testnats.StartThreeNode(t)
	const (
		messages = 64
		hosts    = 4
	)
	connections := make([]*natsx.Conn, hosts)
	for i := range connections {
		connections[i] = openIntegrationHost(t, cluster.Servers[i%len(cluster.Servers)].URL(), 3)
	}
	spec := bus.ConsumerSpec{
		Name: "proc-scale", Subject: "aegis.test.scale", AckWait: 5 * time.Second,
		MaxDeliver: 20, MaxAckPending: 8, Concurrency: 2,
	}
	release := make(chan struct{})
	firstTwo := make(chan struct{})
	var entered atomic.Int64
	var enteredOnce sync.Once
	var handled sync.WaitGroup
	handled.Add(messages)
	var commits sync.Map
	var duplicates atomic.Int64
	var globalActive, globalMax atomic.Int64
	localMax := make([]atomic.Int64, hosts)
	startHost := func(index int) {
		var localActive atomic.Int64
		err := connections[index].Bus().Consume(context.Background(), spec, func(_ context.Context, message bus.Message) error {
			if index < 2 && entered.Add(1) == 2 {
				enteredOnce.Do(func() { close(firstTwo) })
			}
			local := localActive.Add(1)
			for {
				maximum := localMax[index].Load()
				if local <= maximum || localMax[index].CompareAndSwap(maximum, local) {
					break
				}
			}
			global := globalActive.Add(1)
			for {
				maximum := globalMax.Load()
				if global <= maximum || globalMax.CompareAndSwap(maximum, global) {
					break
				}
			}
			if index < 2 {
				<-release
			}
			_, loaded := commits.LoadOrStore(string(message.Data()), true)
			if loaded {
				duplicates.Add(1)
			}
			time.Sleep(time.Millisecond)
			globalActive.Add(-1)
			localActive.Add(-1)
			handled.Done()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	startHost(0)
	startHost(1)
	for i := range messages {
		if _, err := connections[0].BusV2().PublishMessage(context.Background(), bus.Publication{Subject: spec.Subject, MsgID: fmt.Sprintf("scale-%03d", i), Data: []byte(fmt.Sprintf("event-%03d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	<-firstTwo
	startHost(2)
	startHost(3)
	close(release)
	done := make(chan struct{})
	go func() { handled.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("scaled hosts did not drain the backlog")
	}
	if duplicates.Load() != 0 {
		t.Fatalf("%d duplicate commits", duplicates.Load())
	}
	if globalMax.Load() > 8 {
		t.Fatalf("global unacknowledged handler maximum = %d, want <= 8", globalMax.Load())
	}
	for i := range localMax {
		if localMax[i].Load() > 2 {
			t.Errorf("host %d local maximum = %d, want <= 2", i, localMax[i].Load())
		}
	}
	var info struct {
		Config struct {
			Durable       string `json:"durable_name"`
			FilterSubject string `json:"filter_subject"`
			MaxAckPending int    `json:"max_ack_pending"`
			AckWait       int64  `json:"ack_wait"`
			MaxDeliver    int    `json:"max_deliver"`
		} `json:"config"`
		NumPending    uint64 `json:"num_pending"`
		NumAckPending uint64 `json:"num_ack_pending"`
	}
	var infoErr error
	waitCondition(t, 3*time.Second, func() bool {
		infoErr = cluster.Servers[0].JS("CONSUMER.INFO.AEGIS.proc-scale", nil, &info)
		return infoErr == nil && info.NumPending == 0 && info.NumAckPending == 0
	}, "consumer did not settle all acknowledgements")
	if infoErr != nil {
		t.Fatal(infoErr)
	}
	if info.Config.Durable != "proc-scale" || info.Config.MaxAckPending != 8 || info.Config.MaxDeliver != 20 || info.Config.FilterSubject != spec.Subject || info.NumPending != 0 || info.NumAckPending != 0 {
		t.Fatalf("consumer info = %+v", info)
	}
}
