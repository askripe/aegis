package main

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestPRC19SecondHostJoins pins PRC-19's "Second host joins" on the production
// host composition: host A derives and creates the durable consumer of its
// process type (proc-writer); when host B starts with the same procedures it
// reuses that durable (same creation time, same configuration, no second
// consumer on the stream), and a message published afterwards is processed
// once through the shared durable.
func TestPRC19SecondHostJoins(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), writeRoleProcess(t))

	type consumerInfo struct {
		Created string `json:"created"`
		Config  struct {
			Durable        string   `json:"durable_name"`
			FilterSubject  string   `json:"filter_subject"`
			FilterSubjects []string `json:"filter_subjects"`
			AckPolicy      string   `json:"ack_policy"`
		} `json:"config"`
		AckFloor struct {
			Stream uint64 `json:"stream_seq"`
		} `json:"ack_floor"`
	}
	type streamInfo struct {
		State struct {
			Consumers int `json:"consumer_count"`
		} `json:"state"`
	}
	readConsumer := func() (consumerInfo, error) {
		var info consumerInfo
		err := server.JS("CONSUMER.INFO.AEGIS.proc-writer", nil, &info)
		return info, err
	}
	readStream := func() streamInfo {
		var info streamInfo
		if err := server.JS("STREAM.INFO.AEGIS", nil, &info); err != nil {
			t.Fatal(err)
		}
		return info
	}
	startHost := func(name string) (context.CancelCauseFunc, chan error) {
		var output lockedBuf
		logger := slog.New(slog.NewJSONHandler(&output, nil))
		ctx, cancel := context.WithCancelCause(context.Background())
		result := make(chan error, 1)
		go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.RoleHost}, logger) }()
		admin := waitAdminAddress(t, &output, "admin", result)
		response := getEventually(t, "http://"+admin+"/readyz")
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("%s readyz = %d; output=%s", name, response.StatusCode, output.String())
		}
		return cancel, result
	}
	stopHost := func(cancel context.CancelCauseFunc, result chan error) {
		cancel(core.Stop{Signal: "SIGTERM"})
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}

	cancelA, resultA := startHost("host A")
	var created consumerInfo
	waitCondition(t, 10*time.Second, func() bool {
		info, err := readConsumer()
		if err != nil {
			return false
		}
		created = info
		return true
	}, "host A did not create the durable proc-writer")
	filters := func(info consumerInfo) string {
		return info.Config.FilterSubject + strings.Join(info.Config.FilterSubjects, ",")
	}
	if created.Config.Durable != "proc-writer" || filters(created) != "aegis.test.writer,aegis.res.writer,aegis.wait.writer,aegis.timer.writer,aegis.sig.writer" || created.Config.AckPolicy != "explicit" {
		t.Fatalf("host A durable = %+v, want durable proc-writer on the five writer subjects with explicit ack", created.Config)
	}
	consumersBefore := readStream().State.Consumers

	cancelB, resultB := startHost("host B")
	joined, err := readConsumer()
	if err != nil {
		t.Fatalf("proc-writer after host B joined: %v", err)
	}
	if joined.Created != created.Created || joined.Config.Durable != created.Config.Durable || filters(joined) != filters(created) || joined.Config.AckPolicy != created.Config.AckPolicy {
		t.Fatalf("host B replaced the durable: before %+v after %+v", created, joined)
	}
	if got := readStream().State.Consumers; got != consumersBefore {
		t.Fatalf("stream consumers = %d after host B joined, want %d (no second durable)", got, consumersBefore)
	}

	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	ack, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.test.writer", MsgID: "prc19-shared", Data: []byte(`{"key":"shared"}`)})
	if err != nil {
		t.Fatal(err)
	}
	proc, err := checkConn.Store(store.KindProc)
	if err != nil {
		t.Fatal(err)
	}
	pid := effectrt.ProcessID("writer", "shared")
	waitCondition(t, 10*time.Second, func() bool {
		_, err := proc.Get(context.Background(), "proc.writer."+pid)
		return err == nil
	}, "the shared durable did not deliver to either host")
	waitCondition(t, 10*time.Second, func() bool {
		info, err := readConsumer()
		return err == nil && info.AckFloor.Stream >= ack.Sequence
	}, "the shared durable did not acknowledge the message")
	after, err := readConsumer()
	if err != nil || after.Created != created.Created {
		t.Fatalf("proc-writer after delivery = %+v (%v), want the durable host A created at %s", after, err, created.Created)
	}

	stopHost(cancelB, resultB)
	stopHost(cancelA, resultA)
}
