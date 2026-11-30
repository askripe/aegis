# Procedure Runtime Design

## Implementation map

- `internal/procedure/load.go` parses, validates and compiles procedure and module files once at startup.
- `internal/procedure/model.go` is the validated in-memory model for triggers, checks, actions and steps.
- `internal/procedure/order.go` derives consumer creation order from trigger and publication relationships.
- `internal/celenv/` provides the CEL environment and JSON-oriented value helpers.
- `internal/runner/` executes loaded procedures over injected store, bus, message, YouTrack and logger dependencies.

## Load boundary

The loader reads sorted `*.yaml` procedure files and sorted `modules/*.yaml` files. Modules are declared before their bodies are compiled, allowing validated cross-references. Unknown fields, invalid names, duplicate names or routes, invalid trigger shapes, bad step arguments and CEL compilation errors all prevent startup and name their source file.

The loader produces a closed model: runtime execution does not reinterpret YAML or compile CEL. `ConsumerOrder` places listeners before loaded publishers where the dependency graph permits and uses stable name ordering for remaining choices and cycles.

## Execution boundary

The runner provides one adapter for bus triggers and one for HTTP triggers. Both build the documented `input` object and run the same ordered step engine. Step expressions see only their declared scope; named modules receive explicit parameters. Side-effecting steps use injected interfaces, enforce their call timeout and, for bus inputs, perform configured progress acknowledgement immediately before the call.

`store_put` maps its three modes to `Create`, create-or-keep, and `Put`. `publish_event` derives deterministic message ids from the trigger input. YouTrack project resolution is cached by the runner only after success.

## CEL boundary and rationale

CEL keeps procedure decisions and JSON-oriented transformations in a terminating, mutation-free expression layer whose variables and functions are supplied by aegis. The loader follows CEL's compile-once/evaluate-many model: it parses and checks every expression against the closed environment before external connections open, then stores the executable program in the loaded model.

This boundary was preferred to embedding Lisp, Forth, or a general scripting runtime because the current use case needs expressions rather than an independently programmable process. CEL provides familiar configuration syntax, load-time name and signature checking, and host-controlled extension points without granting expressions direct I/O. Side effects remain explicit runner steps and are therefore visible in the procedure schema.

Custom CEL functions are pure and deterministic: they use only explicit arguments and perform no network, storage, clock, randomness, or mutable-state access. Termination is not a substitute for resource governance; expression-cost and input-size limits remain future hardening if procedure authors become untrusted.

## Verification anchors

- `internal/procedure/load_test.go`, `reasons_test.go` and `dump_test.go` cover the accepted model and refusals.
- `internal/celenv/*_test.go` covers expression semantics and helpers.
- `internal/runner/*_test.go` covers triggers, all step types, error prefixes, timeouts and external effects.
