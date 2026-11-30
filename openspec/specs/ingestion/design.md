# Ingestion Design

This note describes the legacy v1 HTTP handler. The native v2 stage publishes the [MOD-24 payload](spec.md#requirement-mod-24--v2-alert-event-payload).

## Implementation map

- `internal/amhandler/handler.go` owns the hard-coded Alertmanager HTTP endpoint, record creation and `aegis.alert` publication.
- `internal/core/core.go` keeps that endpoint as the fallback route beside procedure-defined HTTP routes.
- `internal/natsx/store.go` and `internal/natsx/bus.go` provide the bounded persistence calls used by the handler.

## Request flow

The handler reads and validates the complete body before detaching work from the request context. It captures receive time once, creates a ULID-backed `record.<id>` value, and retries only the single defined key-collision case. It then counts the top-level `alerts` array and publishes one compact `{record, alert}` event at a time, waiting for each acknowledgement before proceeding.

This ordering implements MOD-3 through MOD-4 and MOD-7 through MOD-22: the stored record is the commit point, acknowledged events follow it in array order, and a partial publish failure leaves the record and earlier events intact.

## HTTP composition

`amhandler.router` performs exact escaped-path and method matching for `/v1/alertmanager`. `core.dispatch` first checks procedure-defined exact paths and otherwise delegates to this router. This preserves the endpoint-specific response contract while allowing `/v1/youtrack` to be procedure-driven.

## Verification anchors

- `internal/amhandler/handler_test.go` covers body validation, stored form, event order, collision and response behaviour.
- `internal/core/http_test.go` covers exact routing and shared-server behaviour.
- `internal/core/reverse_log_test.go` covers composition with the YouTrack route.
