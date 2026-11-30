# Process Lifecycle Design

## Implementation map

- `cmd/aegis/main.go` owns command-line parsing, JSON logging, signal handling and exit status.
- `internal/config/config.go` reads and validates the YAML and environment configuration boundary.
- `internal/core/core.go` composes procedure loading, NATS, runner dependencies, consumers and the shared HTTP server.
- `internal/natsx/natsx.go` reports connection lifecycle and terminal NATS failures.

## Startup

The binary validates flags and configuration before installing signal handling. `core.Run` then loads procedures before any external connection, opens NATS and ensures storage, constructs the runner, creates procedure consumers in derived order, creates any injected consumers, and finally binds the HTTP listener. Any failure before the listener is established is classified as a start failure unless the process was explicitly stopped.

NATS startup connection attempts are spaced by two seconds within the fixed 30-second startup window. After a successful connection, the client retries runtime disconnections indefinitely with a two-second reconnect wait and without buffering failed publications for later replay.

The HTTP server uses one ten-second header-read timeout and disables the general `OPTIONS *` shortcut so all requests follow the exact router contract. Each request is counted until its handler returns, including detached work after a client disconnect.

The server converts net/http diagnostics to WARN `HTTP server error`. An independently ended serve loop is terminal and logs ERROR `HTTP serve`. A graceful-drain failure logs WARN `HTTP shutdown`, forcibly closes remaining requests and preserves the terminal or clean process outcome that initiated shutdown.

## Runtime and shutdown

The running core waits for process cancellation, HTTP serve termination or a terminal NATS failure. On an ordinary signal it closes the listener, drains HTTP requests for at most ten seconds, then cancels consumers and closes NATS. It waits for consumer loops and detached handlers before returning, allowing the binary's final structured record to remain the last output.

## Verification anchors

- `cmd/aegis/main_test.go` and `ytstart_test.go` cover configuration, signals, exits and final records.
- `internal/core/order_test.go`, `core_test.go` and `reuse_test.go` cover startup ordering and cleanup.
- `internal/core/http_test.go` covers server and shutdown behaviour.
