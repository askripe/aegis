# OpenSpec authoring rules

- Treat `spec.md` as normative current behaviour and adjacent `design.md` as non-normative implementation explanation.
- Keep every requirement self-contained and give it at least one meaningful scenario.
- Preserve current `MOD-*`, `IF-*`, `LNK-*`, `YT-*`, `RV-*` and `PRC-*` identifiers exactly.
- Never reuse `LNK-17`, `YT-17`, `RV-24`, provisional `PRC-21` or provisional `PRC-22`.
- Define shared behaviour once in its owning capability and link to it elsewhere.
- Verify design statements against production Go and `procedures/now/`.
- Do not cite owner answers, sessions, rounds, cycles, removed handlers or archived development documents as normative authority.
- Do not add future behaviour from `procedures/later/` to current specs.
- Record unresolved specification/implementation differences as `GAP-*` entries in `docs/v1/traceability.md`.
- Do not require an installed OpenSpec CLI to read, review or maintain these files.
