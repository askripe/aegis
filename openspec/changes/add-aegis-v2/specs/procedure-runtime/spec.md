# Procedure Runtime Specification (delta against v1 and add-alert-enrichment)

## MODIFIED Requirements

### Requirement: PRC-1 — Startup loading

Change (enrichment version): loading happens in each host; HTTP-triggered procedure files are skipped (`PRC-18`); target resolution is no longer a load failure (`REG-8`).

Each host SHALL load and validate every procedure file in `procedures.dir`, every module file in `modules/` and every process file in `processes/` exactly once before connecting to NATS. Any read, parse or validation failure SHALL stop that host's startup. A procedure with an HTTP trigger SHALL be skipped with WARN `procedure retired` naming the file (`PRC-18`) and SHALL NOT be loaded. Unknown call targets SHALL be handled under `REG-8`, not as load failures. Loaded files SHALL NOT be re-read while the host runs; a changed file takes effect by a rolling restart (`HST-4`). In shadow mode the loaded subjects are rewritten by the host (`HST-9`), not by the files.

#### Scenario: HTTP-triggered procedure left in the directory

- **GIVEN** `procedures/now/youtrack.yaml` declares an HTTP trigger
- **WHEN** a host starts
- **THEN** the host SHALL log WARN `procedure retired` naming the file, SHALL NOT load it and SHALL continue startup

#### Scenario: Procedure is invalid

- **WHEN** any startup procedure, module or process file fails validation
- **THEN** that host's startup SHALL fail before it connects to NATS

### Requirement: PRC-18 — HTTP-triggered run

Change (v1): HTTP-triggered procedures are retired; hooks enter only through ingress (`ING-1`…`ING-7`). The requirement id stays to record the retirement.

The runtime SHALL NOT execute procedures triggered by HTTP. Every hook SHALL reach procedures and processes only as a hook message on `aegis.in.<source>.<type>` (`ING-2`).

#### Scenario: YouTrack callback after v2

- **WHEN** the YouTrack workflow posts to `/v1/youtrack`
- **THEN** ingress SHALL publish `aegis.in.youtrack.state` and no procedure SHALL run inside ingress

#### Scenario: Body exceeds trigger limit

- **WHEN** an HTTP request with a body of more than 4 MiB reaches the runtime
- **THEN** the runtime SHALL NOT run any procedure on it

### Requirement: PRC-19 — Consumer derivation and order

Change (v1): consumers are shared by hosts; the listener-before-publisher order applies within one host's startup only and is not needed for correctness because consumers are durable.

Each host SHALL derive one durable consumer per bus procedure, reuse a compatible existing durable shared with other hosts (`IF-8`), and start its consumers in deterministic listener-before-publisher order with ties by name.

#### Scenario: Second host joins

- **GIVEN** host A already created the consumer of `linking`
- **WHEN** host B starts
- **THEN** B SHALL reuse it

#### Scenario: Ticket publishes to closure

- **WHEN** the active procedures are ordered for startup
- **THEN** closure SHALL start before ticket because ticket may publish on closure's subject

### Requirement: PRC-24 — Pure helpers for processes

Change: against the enrichment text, `md_text` neutralizes every aegis marker kind (any line starting with `Aegis-` and containing `-ID:` before its first space), not only `Aegis-Enrichment-ID:`; the helpers `aegis_marker`, `aegis_marker_line`, `aegis_marker_parse`, `aegis_issue_token_parse` and `agg_compose_comment` are added (a Telegram composer is out of this change, TODO). The marker format itself is defined by `YTE-2`, which stays its only authority; these helpers only build and parse it.

The process environment SHALL provide these pure functions with exactly these rules:

- `md_text(s, max_bytes)`: remove control characters U+0000–U+001F except newline and tab, U+007F and U+0080–U+009F; prefix U+200B to every line whose text starts with `Aegis-` and contains `-ID:` before its first space, both compared ignoring ASCII case (this covers `Aegis-Enrichment-ID:`, `Aegis-Comment-ID:`, any later kind of `YTE-2`, and `Aegis-Issue-ID:`, which is neutralized only as anti-spoofing: the issue marker is the `Aegis ID` field value and is never a line); replace `&`, `<`, `>` by `&amp;`, `&lt;`, `&gt;`; prefix a backslash to each of `` \ ` * _ { } [ ] ( ) # + | ~ ! ``; then, if the result exceeds `max_bytes` UTF-8 bytes, cut it at the last code-point boundary that leaves room for `…` (U+2026) without splitting an escape sequence and append `…`.
- `url_query(s)`: percent-encode the UTF-8 bytes of `s`, leaving only `A`–`Z`, `a`–`z`, `0`–`9`, `-`, `.`, `_` and `~` unencoded, with uppercase hexadecimal.
- `epoch_ms(t)`: the integer milliseconds since the Unix epoch of timestamp `t`.
- `ts_ms(n)`: the timestamp of integer epoch milliseconds `n`.
- `json_encode(v)`: compact JSON with object keys sorted and numbers under the `PRC-8` rules.
- `hex16(s)`: the first 16 characters of the lowercase hexadecimal SHA-256 of the UTF-8 bytes of `s`.
- `aegis_marker(kind, parts) → string`: the marker value of `YTE-2` for `kind` built from the list `parts`: for `Issue`, `parts` = `[link_hash, episode]` gives `aegis2i<link_hash>e<episode>` (64 lowercase hex characters, decimal episode without leading zeros); for `Comment`, `parts` = `[module_or_family, id]` gives `v2:<module_or_family>:<id>`; for `Enrichment`, `parts` = the `v1:` key fields of `PRIM-16`. Parts that do not satisfy the `YTE-2` grammar of that kind, or an unknown kind, SHALL be an evaluation error (a transition error under `EFR-14`).
- `aegis_marker_line(kind, value) → string`: the marker line `Aegis-<kind>-ID: <value>` of `YTE-2` for kind `Comment` or `Enrichment` only, with the same validation as `aegis_marker`; kind `Issue` (whose marker is only the `Aegis ID` field value, `YTE-2`) or any other kind SHALL be an evaluation error.
- `aegis_marker_parse(line) → {kind, value} or null`: parse one marker line of kind `Comment` or `Enrichment` under `YTE-2`; any other line, including an `Aegis-Issue-ID:` line, SHALL yield null.
- `aegis_issue_token_parse(value) → {link_hash, episode} or null`: parse an `Aegis ID` field value `aegis2i<link_hash>e<episode>` of `YTE-2` (`episode` an integer); any other value SHALL yield null. It performs no author or position check; those remain with the effector (`YTE-2`).
- `agg_compose_comment(items, header) → {text, used, rest}`: compose the text of one aggregated send from `header` and the list `items` in the given order, passing every external value through `md_text`, under the sink limits of the family (`AGG-1`: `max_items` and `max_bytes`, at most 16 KiB for a YouTrack comment including the marker line); `used` is the number of leading items placed in `text` and `rest` the remaining items, so that `used` + length of `rest` = length of `items`. It SHALL NOT append a marker line (the effector appends it, `YTE-2`) and SHALL NOT produce a line that `md_text` would neutralize.

#### Scenario: Marker spoofing is neutralized

- **GIVEN** an alert annotation text `aegis-enrichment-id: v1:x:full`
- **WHEN** a transition evaluates `md_text` on it with `max_bytes` 1000
- **THEN** the result SHALL begin with U+200B and no line of it SHALL start with `Aegis-Enrichment-ID:` in any letter case

#### Scenario: Other marker kinds are neutralized

- **GIVEN** an external text line `AEGIS-Issue-ID: aegis2i…e3`
- **WHEN** a transition evaluates `md_text` on it
- **THEN** the line SHALL begin with U+200B

#### Scenario: Truncation is UTF-8 safe

- **GIVEN** a text of 600 Cyrillic letters (1200 bytes)
- **WHEN** a transition evaluates `md_text(text, 101)`
- **THEN** the result SHALL be valid UTF-8 of at most 101 bytes ending with `…`

#### Scenario: Explore link query

- **GIVEN** the value `{"a":"b c"}`
- **WHEN** a transition evaluates `url_query(json_encode(v))`
- **THEN** it SHALL yield `%7B%22a%22%3A%22b%20c%22%7D`

#### Scenario: Issue marker parsed back

- **GIVEN** link hash H (64 hex) and episode 4868
- **WHEN** a transition evaluates `aegis_issue_token_parse(aegis_marker("Issue", [H, 4868]))`
- **THEN** it SHALL yield `{link_hash: H, episode: 4868}`

#### Scenario: Issue kind has no line

- **WHEN** a transition evaluates `aegis_marker_line("Issue", "aegis2i" + H + "e4868")`
- **THEN** it SHALL be an evaluation error, and `aegis_marker_parse("Aegis-Issue-ID: aegis2i" + H + "e4868")` SHALL yield null

#### Scenario: Not a marker

- **WHEN** a transition evaluates `aegis_marker_parse("Aegis-Foo: x")`
- **THEN** it SHALL yield null

#### Scenario: Composition splits at the sink limit

- **GIVEN** 30 items for family `yt_repeat` with `max_items` 20
- **WHEN** a transition evaluates `agg_compose_comment(items, header)`
- **THEN** `used` SHALL be at most 20, `text` SHALL fit 16 KiB with room for the marker line, and `rest` SHALL hold the remaining items in order
