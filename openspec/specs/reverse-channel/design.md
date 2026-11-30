# Reverse Channel Design

## Implementation map

- `procedures/now/youtrack.yaml` publishes accepted HTTP input to `aegis.youtrack`.
- `procedures/now/closure.yaml` consumes that subject and performs indexed close-link transitions.
- `procedures/now/ticket.yaml` is the other producer of closure events after a resolved poll.
- `internal/core/core.go` composes the HTTP procedure route and starts the derived consumer set.

## Inbound path

The generic HTTP runner validates the common JSON and size boundary, assigns a request ULID and executes `youtrack.yaml`. Its `raw` publication preserves the accepted JSON bytes for the closure consumer, while `core.dispatch` preserves exact route matching. Authentication and workflow installation remain outside this repository boundary.

## Closure path

`closure.yaml` rejects non-object payloads, stops early unless `resolved` is boolean true, and then resolves `ticket.<issue>` to a link. Each absent, non-open, ticketless or mismatched state has an explicit successful stop. Only a matching open link reaches the single overwrite to the closed form.

The procedure sends progress before both reads and the write. Redelivery re-enters from the index read, so a completed write naturally moves the next execution to the non-open stop. No production code outside this procedure performs the open-to-closed transition.

## Verification anchors

- `internal/youtrack/youtrack_test.go` covers the HTTP procedure.
- `internal/closure/closure_test.go` covers the state table, write and redelivery boundary.
- `internal/core/youtrack_test.go` and `closure_test.go` cover routing and consumer wiring.
