# Linking Design

This note describes the legacy v1 ordered procedure. The native v2 `link` process uses [LNK-2](spec.md#requirement-lnk-2--linking-input).

## Implementation map

- `procedures/now/linking.yaml` is the active linking procedure.
- `procedures/now/modules/records.yaml` validates event and record shapes and selects an alert.
- `procedures/now/modules/links.yaml` decodes the shared link representation.
- `internal/runner/` supplies the generic execution machinery; there is no separate production linking handler.

## State transition

The procedure validates the exact MOD-15 payload, reads the referenced record, selects the alert and hashes `labels.alertname` to form the identity and `link.<hash>` key. A missing or closed link plus a firing alert opens a new episode using the input event sequence. An open link retains its episode. A resolved alert without an open link and unknown link states stop without mutation.

After establishing the link state, the procedure create-or-keeps the episode member and publishes the exact `aegis.link` payload. Its message id is derived by the generic runner from the bus input, so redelivery suppresses duplicate publication while preserving a failed earlier state transition.

## Ordering and failure boundary

The active YAML expresses the required order directly: record read, link read, optional link write, member write, publication, outcome log. Each store or bus operation has its own progress expression. A failure prevents later steps but does not roll back completed writes.

## Verification anchors

- `internal/linker/linking_test.go` and `internal/linker/linker_test.go` exercise the active YAML behaviour.
- `internal/core/linking_test.go` verifies production wiring through the generic runner.
- The two active module files are the shared validation boundary used by linking and ticketing.
