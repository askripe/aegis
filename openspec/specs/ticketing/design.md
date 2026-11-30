# Ticketing Design

This note describes the legacy v1 ordered procedure. Native v2 uses [YT-2](spec.md#requirement-yt-2--ticketing-input) for ticket input and [YT-20](spec.md#requirement-yt-20--v2-issue-description) for its issue description.

## Implementation map

- `procedures/now/ticket.yaml` is the active ticketing procedure.
- `procedures/now/modules/records.yaml` and `modules/links.yaml` provide shared decoding checks.
- `internal/ticket/client.go` implements authenticated YouTrack resolve, create, comment and poll requests.
- `internal/runner/` executes the procedure and caches successful project resolution.

## Branches and commit order

The procedure reads the current link and referenced alert before branching. A non-open link stops. An open link without a ticket validates creation-only text fields, creates the issue, logs its readable id, create-or-keeps `ticket.<id>`, then overwrites the link with the ticket attached. These ordered effects intentionally allow a created issue or stale index to remain if a later commit step fails.

An open link with a ticket polls first. An unresolved result validates comment-only fields and adds the comment. A resolved result publishes the compact closure event instead. The branches do not evaluate expressions they do not use.

## YouTrack adapter

`ticket.httpClient` appends fixed API paths to the configured base URL, supplies Bearer authentication, refuses redirects as non-2xx responses and applies a ten-second request timeout. It never includes the token, request body or response body in errors. Poll decoding accepts only null or a number within the specified epoch-millisecond range.

## Verification anchors

- `internal/ticket/ticket_test.go`, `poll_test.go` and wiring tests cover request and branch semantics.
- `internal/runner/youtrack_test.go` covers generic step integration and successful resolution caching.
- `internal/core/ticket_test.go` verifies production procedure wiring.
