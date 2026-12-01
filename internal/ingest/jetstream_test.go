package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	aegishost "github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
	natsserver "github.com/nats-io/nats-server/v2/server"
)

type storedWireMessage struct {
	Subject string `json:"subject"`
	Data    []byte `json:"data"`
	Headers []byte `json:"hdrs"`
}

func readWireMessage(t *testing.T, server *testnats.Server, sequence uint64) storedWireMessage {
	t.Helper()
	var response struct {
		Message storedWireMessage `json:"message"`
	}
	if err := server.JS("STREAM.MSG.GET.AEGIS", map[string]uint64{"seq": sequence}, &response); err != nil {
		t.Fatalf("read stream message %d: %v", sequence, err)
	}
	return response.Message
}

func TestJetStreamHookStageEndToEnd(t *testing.T) {
	server := testnats.Start(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	configuration := natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records",
		Replicas: 1, Logger: logger,
	}
	host, err := natsx.OpenRole(context.Background(), configuration, natsx.RoleHost)
	if err != nil {
		t.Fatalf("open host: %v", err)
	}
	stage, err := New(host.Records(), host.Data(), host.StreamPublisher(), Options{Concurrency: 2, NakDelay: 10 * time.Millisecond}, logger)
	if err != nil {
		host.Close()
		t.Fatal(err)
	}
	consumerContext, stopConsumer := context.WithCancel(context.Background())
	// Exercise the consuming-side creation path separately from host provision.
	// bus.ConsumerSpec currently cannot express provision's DeliverAll policy.
	if err := server.DeleteConsumer("AEGIS", "stage-ingest"); err != nil {
		stopConsumer()
		host.Close()
		t.Fatalf("reset consuming-side fixture: %v", err)
	}
	// The host's consumer driver joins the durable with the spec cmd/aegis
	// passes as host.Options.Ingest.
	consumer := stage.Consumer()
	if err := aegishost.NewEffectConsumerDriver(nil, "AEGIS", host.Bus(), nil, logger).Start(consumerContext, consumer.Spec, consumer.Handler); err != nil {
		stopConsumer()
		host.Close()
		t.Fatalf("start stage: %v", err)
	}
	ingressConfiguration := configuration
	ingressConfiguration.IngressDedupWindow = 10 * time.Minute
	firstConnection, err := natsx.OpenRole(context.Background(), ingressConfiguration, natsx.RoleIngress)
	if err != nil {
		stopConsumer()
		host.Close()
		t.Fatalf("open first ingress: %v", err)
	}
	secondConnection, err := natsx.OpenRole(context.Background(), ingressConfiguration, natsx.RoleIngress)
	if err != nil {
		firstConnection.Close()
		stopConsumer()
		host.Close()
		t.Fatalf("open second ingress: %v", err)
	}
	t.Cleanup(func() {
		secondConnection.Close()
		firstConnection.Close()
		stopConsumer()
		host.Close()
	})
	received := time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC)
	newHandler := func(instance string, connection *natsx.Conn) *ingress.Server {
		handler, err := ingress.New(connection.BusV2(), ingress.Options{
			InstanceID: instance, MaxPayload: 1 << 20, PublishTimeout: time.Second,
			Sources: map[string]config.SourceConfig{"alertmanager": {AuthKind: "none"}},
			Now:     func() time.Time { return received },
		}, logger)
		if err != nil {
			t.Fatal(err)
		}
		return handler
	}
	first := newHandler("ingress-A", firstConnection)
	second := newHandler("ingress-B", secondConnection)
	body := []byte(`{"alerts":[{"status":"firing"}]}`)
	post := func(handler *ingress.Server) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, ingress.AlertmanagerPath, bytes.NewReader(body))
		request.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		request.Header.Set("tracestate", "vendor=value")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	if response := post(first); response.Code != 200 {
		t.Fatalf("first response = %d: %s", response.Code, response.Body.String())
	}
	dedupKey, err := ingress.AlertmanagerDedupKey(body)
	if err != nil {
		t.Fatal(err)
	}
	key := RecordKey(received, dedupKey, 1)
	deadline := time.Now().Add(8 * time.Second)
	for {
		_, recordErr := host.Records().Get(context.Background(), key)
		info, infoErr := server.Stream("AEGIS")
		if recordErr == nil && infoErr == nil && info.State.LastSeq == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stage did not converge: record %v, stream %+v, info error %v", recordErr, info, infoErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	response := post(second)
	if response.Code != 200 {
		t.Fatalf("second response = %d: %s", response.Code, response.Body.String())
	}
	var answer struct {
		Accepted  string `json:"accepted"`
		Duplicate bool   `json:"duplicate"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil || !answer.Duplicate || answer.Accepted != "in:"+dedupKey {
		t.Fatalf("duplicate response = %s, err %v", response.Body.String(), err)
	}
	info, err := server.Stream("AEGIS")
	if err != nil || info.State.LastSeq != 2 || info.State.Msgs != 2 {
		t.Fatalf("stream after duplicate = %+v, err %v", info.State, err)
	}
	entry, err := host.Records().Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	record, err := decodeRecord(entry.Value)
	if err != nil || record.ReceivedAt != received.UTC().Format("2006-01-02T15:04:05.000Z") || !bytes.Equal(record.Body, body) {
		t.Fatalf("stored record = %+v, err %v", record, err)
	}
	hookMessage := readWireMessage(t, server, 1)
	alertMessage := readWireMessage(t, server, 2)
	if alertMessage.Subject != "aegis.alert" || rawHeader(alertMessage.Headers, "Nats-Msg-Id") != "alertmanager:"+key[7:]+":0" {
		t.Fatalf("alert wire message = %+v, headers %q", alertMessage, alertMessage.Headers)
	}
	hookTrace := rawHeader(hookMessage.Headers, "traceparent")
	alertTrace := rawHeader(alertMessage.Headers, "traceparent")
	if !strings.Contains(hookTrace, "4bf92f3577b34da6a3ce929d0e0e4736") || !strings.Contains(alertTrace, "4bf92f3577b34da6a3ce929d0e0e4736") {
		t.Fatalf("trace was not continued: hook %q alert %q", hookTrace, alertTrace)
	}
	if rawHeader(alertMessage.Headers, "tracestate") != "vendor=value" {
		t.Fatalf("tracestate was not continued: %q", alertMessage.Headers)
	}
	wantHookAt := strconv.FormatInt(received.UnixMilli(), 10)
	if rawHeader(hookMessage.Headers, ingress.HookAtHeader) != wantHookAt || rawHeader(alertMessage.Headers, ingress.HookAtHeader) != wantHookAt {
		t.Fatalf("hook acceptance header changed: hook %q alert %q", hookMessage.Headers, alertMessage.Headers)
	}
	if rawHeader(hookMessage.Headers, ingress.HookSourceHeader) != "alertmanager" || rawHeader(alertMessage.Headers, ingress.HookSourceHeader) != "alertmanager" {
		t.Fatalf("hook source header not carried to the alert event (D-24): hook %q alert %q", hookMessage.Headers, alertMessage.Headers)
	}
	var event map[string]any
	if err := json.Unmarshal(alertMessage.Data, &event); err != nil || event["schema_version"] != float64(2) || event["record"] != key || event["alert"] != float64(0) {
		t.Fatalf("alert payload = %s, err %v", alertMessage.Data, err)
	}
}

func TestRealJetStreamEncodedPayloadBoundary(t *testing.T) {
	const maxPayload = 128 << 10
	server := testnats.StartWith(t, natsserver.Options{
		MaxPayload: maxPayload,
		Users:      testnats.Users(testnats.Password, nil),
	})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	configuration := natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records",
		Replicas: 1, Logger: logger,
	}
	host, err := natsx.OpenRole(context.Background(), configuration, natsx.RoleHost)
	if err != nil {
		t.Fatalf("provision stream and stage consumer: %v", err)
	}
	host.Close()
	configuration.IngressDedupWindow = 10 * time.Minute
	connection, err := natsx.OpenRole(context.Background(), configuration, natsx.RoleIngress)
	if err != nil {
		t.Fatalf("open ingress: %v", err)
	}
	t.Cleanup(connection.Close)
	received := time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC)
	handler, err := ingress.New(connection.BusV2(), ingress.Options{
		InstanceID: "ingress-boundary", MaxPayload: maxPayload, PublishTimeout: time.Second,
		Sources: map[string]config.SourceConfig{"alertmanager": {AuthKind: "none"}},
		Now:     func() time.Time { return received },
	}, logger)
	if err != nil {
		t.Fatal(err)
	}

	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tracestate := "vendor=" + strings.Repeat("v", 20000-len("vendor="))
	hookAt := strconv.FormatInt(received.UnixMilli(), 10)
	wireSize := func(body []byte) int {
		dedupKey, err := ingress.AlertmanagerDedupKey(body)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(ingress.HookEnvelope{
			Version: 1, Kind: "hook", Source: "alertmanager", Type: "notification",
			DedupKey: dedupKey, ReceivedAt: "2026-11-24T10:00:00.123Z",
			Ingress: "ingress-boundary", Principal: "none", Body: body,
		})
		if err != nil {
			t.Fatal(err)
		}
		size := len(data) + len("NATS/1.0\r\n\r\n")
		for _, header := range [][2]string{
			{"Nats-Msg-Id", "in:" + dedupKey}, {"Traceparent", parent},
			{"Tracestate", tracestate}, {ingress.HookAtHeader, hookAt},
			{ingress.HookSourceHeader, "alertmanager"},
		} {
			size += len(header[0]) + len(header[1]) + len(": \r\n")
		}
		return size
	}
	bodyOfSize := func(size int) []byte {
		return []byte(`"` + strings.Repeat("x", size-2) + `"`)
	}
	probe := bodyOfSize(1024)
	overhead := wireSize(probe) - len(probe)
	exact := bodyOfSize(maxPayload - overhead)
	if got := wireSize(exact); got != maxPayload {
		t.Fatalf("independent fixture has wire size %d, want %d", got, maxPayload)
	}
	if len(exact) > maxPayload-(16<<10) {
		t.Fatal("fixture must pass the independent raw-body reserve")
	}
	post := func(body []byte) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, ingress.AlertmanagerPath, bytes.NewReader(body))
		request.Header.Set("traceparent", parent)
		request.Header.Set("tracestate", tracestate)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	if response := post(exact); response.Code != http.StatusOK {
		t.Fatalf("exact max_payload hook = %d: %s", response.Code, response.Body.String())
	}
	wire := readWireMessage(t, server, 1)
	if got := len(wire.Data) + len(wire.Headers); got != maxPayload {
		t.Fatalf("stored NATS wire payload = %d, want exactly %d (headers %d data %d)", got, maxPayload, len(wire.Headers), len(wire.Data))
	}
	oneOver := bodyOfSize(len(exact) + 1)
	if response := post(oneOver); response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("max_payload+1 hook = %d: %s", response.Code, response.Body.String())
	}
	info, err := server.Stream("AEGIS")
	if err != nil || info.State.Msgs != 1 || info.State.LastSeq != 1 {
		t.Fatalf("oversized message changed stream: %+v, err %v", info.State, err)
	}
}

func rawHeader(headers []byte, name string) string {
	for _, line := range strings.Split(string(headers), "\r\n") {
		key, value, found := strings.Cut(line, ":")
		if found && strings.EqualFold(key, name) {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
