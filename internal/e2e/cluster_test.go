package e2e

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func TestTask91ThreeNodeJetStream(t *testing.T) {
	t.Run("replicated_cas_and_shared_durable_consumer", func(t *testing.T) {
		cluster := testnats.StartThreeNode(t)
		connections := make([]*natsx.Conn, len(cluster.Servers))
		for i, server := range cluster.Servers {
			connections[i] = openE2EHost(t, server.URL(), 3)
		}
		var stream struct {
			Config struct {
				Replicas int `json:"num_replicas"`
			} `json:"config"`
			Cluster struct {
				Leader   string `json:"leader"`
				Replicas []struct {
					Name    string `json:"name"`
					Current bool   `json:"current"`
				} `json:"replicas"`
			} `json:"cluster"`
		}
		var infoErr error
		waitE2E(t, 10*time.Second, func() bool {
			infoErr = cluster.Servers[0].JS("STREAM.INFO.AEGIS", nil, &stream)
			if infoErr != nil || stream.Config.Replicas != 3 || stream.Cluster.Leader == "" || len(stream.Cluster.Replicas) != 2 {
				return false
			}
			for _, replica := range stream.Cluster.Replicas {
				if !replica.Current {
					return false
				}
			}
			return true
		}, func() string { return fmt.Sprintf("R3 stream did not settle: %+v, error=%v", stream, infoErr) })

		// A round is the Create of a fresh key and an immediate three-way CAS
		// race from its revision. nats-server can refuse every CAS of a round
		// while the acknowledged Create is still being applied, so a round
		// without a winner is repeated on a new key (at most five rounds); a
		// won round must have exactly one winner and ErrRevision for the others.
		const maxCASRounds = 5
		won := false
		for round := 1; round <= maxCASRounds && !won; round++ {
			key := fmt.Sprintf("link.e2e.cluster.cas.%d", round)
			createdRevision, err := connections[0].Data().Create(context.Background(), key, []byte(`{"writer":"initial"}`))
			if err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			results := make(chan error, len(connections))
			for i, conn := range connections {
				go func() {
					<-start
					_, err := conn.Data().Update(context.Background(), key, []byte(fmt.Sprintf(`{"writer":%d}`, i)), createdRevision)
					results <- err
				}()
			}
			close(start)
			successes := 0
			conflicts := 0
			for range connections {
				err := <-results
				switch {
				case err == nil:
					successes++
				case errors.Is(err, store.ErrRevision):
					conflicts++
				default:
					t.Fatalf("round %d: unexpected CAS result: %v", round, err)
				}
			}
			if successes == 0 {
				t.Logf("round %d: CAS successes=0 conflicts=%d; repeating on a fresh key", round, conflicts)
				continue
			}
			if successes != 1 || conflicts != len(connections)-1 {
				t.Fatalf("round %d: CAS successes=%d conflicts=%d, want one and %d", round, successes, conflicts, len(connections)-1)
			}
			won = true
		}
		if !won {
			t.Fatalf("no CAS round had a winner in %d rounds", maxCASRounds)
		}

		const messages = 48
		spec := bus.ConsumerSpec{
			Name: "proc-e2e-three-node", Subject: "aegis.test.three_node",
			AckWait: 2 * time.Second, MaxDeliver: 20, MaxAckPending: 6, Concurrency: 2,
		}
		var handled sync.WaitGroup
		handled.Add(messages)
		var commits sync.Map
		var duplicates atomic.Int64
		var globalActive, globalMax atomic.Int64
		localMax := make([]atomic.Int64, len(connections))
		for i, conn := range connections {
			var localActive atomic.Int64
			if err := conn.Bus().Consume(context.Background(), spec, func(_ context.Context, message bus.Message) error {
				local := localActive.Add(1)
				updateMaximum(&localMax[i], local)
				global := globalActive.Add(1)
				updateMaximum(&globalMax, global)
				if _, loaded := commits.LoadOrStore(string(message.Data()), true); loaded {
					duplicates.Add(1)
				}
				time.Sleep(time.Millisecond)
				globalActive.Add(-1)
				localActive.Add(-1)
				handled.Done()
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		for i := range messages {
			conn := connections[i%len(connections)]
			if _, err := conn.BusV2().PublishMessage(context.Background(), bus.Publication{
				Subject: spec.Subject, MsgID: fmt.Sprintf("three-node-%03d", i), Data: []byte(fmt.Sprintf("event-%03d", i)),
			}); err != nil {
				t.Fatal(err)
			}
		}
		done := make(chan struct{})
		go func() { handled.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Fatal("three-node shared consumer did not drain the backlog")
		}
		if duplicates.Load() != 0 {
			t.Fatalf("duplicate commits=%d", duplicates.Load())
		}
		if globalMax.Load() > 6 {
			t.Fatalf("global in-flight maximum=%d, want <= 6", globalMax.Load())
		}
		for i := range localMax {
			if localMax[i].Load() > 2 {
				t.Errorf("connection %d local in-flight maximum=%d, want <= 2", i, localMax[i].Load())
			}
		}
		var consumer struct {
			Config struct {
				Durable       string `json:"durable_name"`
				MaxAckPending int    `json:"max_ack_pending"`
			} `json:"config"`
			NumPending    uint64 `json:"num_pending"`
			NumAckPending uint64 `json:"num_ack_pending"`
		}
		waitE2E(t, 5*time.Second, func() bool {
			infoErr = cluster.Servers[1].JS("CONSUMER.INFO.AEGIS.proc-e2e-three-node", nil, &consumer)
			return infoErr == nil && consumer.NumPending == 0 && consumer.NumAckPending == 0
		}, func() string { return fmt.Sprintf("shared consumer did not settle: %+v, error=%v", consumer, infoErr) })
		if consumer.Config.Durable != spec.Name || consumer.Config.MaxAckPending != spec.MaxAckPending {
			t.Fatalf("shared consumer config=%+v", consumer.Config)
		}
	})

	t.Run("node_and_host_loss_before_commit_redelivers_once", func(t *testing.T) {
		cluster := testnats.StartThreeNode(t)
		first := openE2EHost(t, cluster.Servers[0].URL(), 3)
		second := openE2EHost(t, cluster.Servers[1].URL(), 3)
		observer := openE2EHost(t, cluster.Servers[2].URL(), 3)
		spec := bus.ConsumerSpec{
			Name: "proc-e2e-node-loss", Subject: "aegis.test.node_loss",
			AckWait: 400 * time.Millisecond, MaxDeliver: 20, MaxAckPending: 1, Concurrency: 1,
		}
		fetched := make(chan struct{})
		release := make(chan struct{})
		var fetchedOnce sync.Once
		if err := first.Bus().Consume(context.Background(), spec, func(context.Context, bus.Message) error {
			fetchedOnce.Do(func() { close(fetched) })
			<-release
			return errors.New("host and node stopped before commit and acknowledgement")
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := second.BusV2().PublishMessage(context.Background(), bus.Publication{
			Subject: spec.Subject, MsgID: "node-loss-once", Data: []byte(`{"event":"once"}`),
		}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-fetched:
		case <-time.After(5 * time.Second):
			t.Fatal("first host did not fetch the clustered delivery")
		}
		var commits, duplicateCommits atomic.Int64
		commitErrors := make(chan error, 4)
		if err := second.Bus().Consume(context.Background(), spec, func(_ context.Context, message bus.Message) error {
			_, err := second.Data().Create(context.Background(), "link.e2e.cluster.node_loss", message.Data())
			if errors.Is(err, store.ErrExists) {
				duplicateCommits.Add(1)
				return nil
			}
			if err != nil {
				select {
				case commitErrors <- err:
				default:
				}
				return err
			}
			commits.Add(1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		cluster.Servers[0].Stop()
		closed := make(chan struct{})
		go func() { first.Close(); close(closed) }()
		close(release)
		waitE2E(t, 10*time.Second, func() bool { return commits.Load() == 1 }, func() string {
			return fmt.Sprintf("surviving host did not commit redelivery: commits=%d duplicates=%d", commits.Load(), duplicateCommits.Load())
		})
		select {
		case err := <-commitErrors:
			t.Fatalf("redelivery commit failed: %v", err)
		default:
		}
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("stopped host did not finish closing")
		}
		entry, err := observer.Data().Get(context.Background(), "link.e2e.cluster.node_loss")
		if err != nil {
			t.Fatal(err)
		}
		if string(entry.Value) != `{"event":"once"}` {
			t.Fatalf("replicated redelivery record=%s", entry.Value)
		}
		time.Sleep(900 * time.Millisecond)
		if commits.Load() != 1 || duplicateCommits.Load() != 0 {
			t.Fatalf("commits=%d duplicate commits=%d after AckWait, want one and zero", commits.Load(), duplicateCommits.Load())
		}
	})
}

func updateMaximum(maximum *atomic.Int64, value int64) {
	for {
		current := maximum.Load()
		if value <= current || maximum.CompareAndSwap(current, value) {
			return
		}
	}
}
