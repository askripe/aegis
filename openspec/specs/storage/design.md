# Storage Design

## Implementation map

- `internal/store/store.go` defines the bucket-neutral `Store` interface and sentinel errors.
- `internal/natsx/store.go` adapts JetStream KV operations and error classes.
- `internal/natsx/ensure.go` creates or checks the stream and both KV buckets.
- `internal/natsx/natsx.go` exposes separate records and data stores from one connection.

## Store separation

The core passes the records bucket to ingestion and exposes both buckets to the procedure runner as `records` and `data`. The interface deliberately has no delete operation. `Create` represents create-only state, while `Put` represents the explicit overwrite semantics used for link state.

At start, `natsx.ensure` creates missing resources with file storage. It treats storage, stream subjects and bucket TTL as compatibility-critical; differences stop startup. Other observed limits produce a structured warning and are not mutated. Existing resources are never recreated or silently changed.

## Error and timeout boundary

The adapter maps JetStream key-exists, not-found, invalid-key and maximum-payload failures to stable store sentinels while preserving the underlying cause. Each runtime operation receives the shared five-second call deadline.

## Verification anchors

- `internal/natsx/store_test.go` covers operations, error mapping and timeouts.
- `internal/natsx/ensure_test.go` covers creation, compatibility checks and warnings.
- `internal/store/store.go` is the authoritative implementation boundary for IF-1 through IF-5 and LNK-16.
