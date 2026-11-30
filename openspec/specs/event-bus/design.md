# Event Bus Design

## Implementation map

- `internal/bus/bus.go` defines publication, consumer and delivered-message interfaces.
- `internal/natsx/bus.go` implements acknowledged JetStream publication and durable consumer creation.
- `internal/natsx/loop.go` owns sequential delivery settlement and terminal loop reporting.

## Publication

`natsBus.Publish` creates a NATS message, supplies the caller's value as `Nats-Msg-Id`, applies the shared five-second deadline and returns only the acknowledged stream sequence. JetStream therefore owns duplicate suppression and sequence identity.

## Consumption

`Consume` creates or updates a durable pull consumer with explicit acknowledgement, one pending message, deliver-new policy and the default acknowledgement and delivery limits. Startup waits until the server holds the first pull request, preventing the core from announcing a consumer before it can receive publications.

One `loop` handles one delivery completely before requesting the next. Success is acknowledged. A retryable handler failure is left unacknowledged; the final failed delivery is terminated. Metadata, acknowledgement, terminal and pull failures are logged at the settlement boundary rather than inside procedures.

A delivery without JetStream metadata is terminated and logged as ERROR `consumer message without metadata`. Repeated identical pull errors are logged immediately and then at most once per 60 seconds until either the error changes or a message is received.

## Verification anchors

- `internal/natsx/bus_test.go` covers publication acknowledgement and identity.
- `internal/natsx/consumer_test.go` and `internal/natsx/firstpull_test.go` cover consumer configuration and readiness.
- `internal/natsx/loop.go` is the direct implementation of IF-9 through IF-13 and IF-24.
