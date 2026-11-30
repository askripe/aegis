# youtrack-effector Specification

## Purpose

Define the v2 YouTrack effector: a separate, horizontally scaled process that is the only component calling the YouTrack REST API. It keeps the enrichment operations of PRIM-14…PRIM-17 and adds the verbs that the ticket, closure, reconciliation, aggregation and commands modules need: `get_issue`, `search_issues`, `create_issue`, `update_fields`, `set_state`, `link_issues`, and the two-way comment verbs `count_comments`, `delete_comments` and `append_comment`. This capability owns the issue marker in the custom field `Aegis ID` and the comment marker line, the recognition of aegis's own comments, the duplicate protection of `create_issue` (create-only intent record, `sent.<cmd_id>`, `Aegis ID` field, exact field search after a lost answer), the effector-owned eventual outcome of every YouTrack write (no `uncertain` result reaches a caller), the read-and-compare reconciliation of the idempotent writes, the settings lists of what aegis may write, the cross-instance per-issue write lock, and the default rate-limit keys of YouTrack. Aggregation of comments (when to append, when to delete, which comment to keep) is module logic and is not decided here.

Envelopes, subjects, consumers, retry, dead letters and `done`/`sent` records are those of EFC-1…EFC-18; error classes and codes are those of PRIM-3 with the additions below; the manifest and registry entry are those of REG-3, REG-5 and REG-6; buckets and key prefixes are those of IF-14; the shared limiter is RLM-*. REST endpoints and search behaviour cited are those of the YouTrack REST API reference (https://www.jetbrains.com/help/youtrack/devportal/youtrack-rest-api.html) and the YouTrack search reference (https://www.jetbrains.com/help/youtrack/server/search-and-command-attributes.html); they are unverified until the probes in `probes.md` confirm them.

## Requirements

### Requirement: YTE-1 — Operation set and classes

The YouTrack effector SHALL execute exactly the operations below, each addressed `youtrack.<op>` on `aegis.cmd.youtrack.<op>` (EFC-1) and declared in its manifest with its class:

| Operation | Class | Duplicate protection and eventual outcome (YTE-22) |
|---|---|---|
| `list_attachments`, `list_comments` | `read` | none (PRIM-14) |
| `count_comments` | `read` | none (YTE-16) |
| `get_issue` | `read` | none (YTE-4) |
| `search_issues` | `read` | none (YTE-5) |
| `attach` | `write_nonidempotent` | name + list, repeat on reliable miss (PRIM-15, PRIM-17) |
| `comment` | `write_nonidempotent` | marker + list, repeat on reliable miss (PRIM-16, PRIM-17) |
| `create_issue` | `write_nonidempotent` | intent record + `sent` + `Aegis ID` field + field search, repeat on reliable miss (YTE-6…YTE-8) |
| `update_fields` | `write_idempotent` | pre-read record + read-compare (YTE-9) |
| `set_state` | `write_idempotent` | pre-read record + read-compare (YTE-10) |
| `link_issues` | `write_idempotent` | pre-read record + read-compare (YTE-11) |
| `delete_comments` | `write_idempotent` | read: an absent comment is deleted (YTE-17) |
| `append_comment` | `write_idempotent` | part marker + read-compare (YTE-18) |

A command for any other `op` SHALL finish `failed` `invalid` `unknown_operation` without a request (PRIM-1). In particular there SHALL be no `find_by_marker` or `search_marked` operation; a marker lookup is `search_issues` with `marker` (YTE-5), and any further convenience read SHALL be added to this table as a named operation.

The manifest (REG-3) SHALL map this table onto its fields as follows:
- `class` per operation exactly as in the table (`read`, `write_idempotent`, `write_nonidempotent`);
- `limits.rate.policies` = `[{key_template: "youtrack.read", rate: 5, burst: 10, reserve_max: 10}, {key_template: "youtrack.write", rate: 2, burst: 4, reserve_max: 4}]` with configured values replacing these defaults (RLM-1, YTE-12), and `limits.rate.pause_group` = `[youtrack.read, youtrack.write]` (RLM-7);
- `replicas_max` = the configured maximum number of instances (default 3), used only for degraded mode (RLM-10);
- `identity` = `{youtrack_login}` (YTE-13);
- `gates` = `{aegis_id_field: open|closed, own_user: known|unknown}`, where `aegis_id_field` is the create gate of YTE-19 and `own_user` the state of PRIM-14.

The effector SHALL NOT write a live instance count into its manifest; readers derive it from the registry heartbeats (REG-5). Every write operation SHALL check `done.<cmd_id>` (EFC-7) and, for `write_nonidempotent` operations, `sent.<cmd_id>` (EFC-6) before anything else, and SHALL take the lock of YTE-12 first and then all rate-limit tokens (RLM-3); a lock refusal SHALL consume no token. A `write_nonidempotent` operation SHALL create `sent.<cmd_id>` only after lock and tokens and SHALL send its write only on a delivery allowed by PRIM-17. A `write_idempotent` operation SHALL NOT create `sent.<cmd_id>`; it is protected by its pre-read record and read-compare (YTE-9).

#### Scenario: Manifest mapping

- **GIVEN** the effector runs with default policies and resolved login `aegis-bot`, and the `Aegis ID` field check of YTE-19 has passed for every configured project
- **WHEN** it registers its manifest
- **THEN** the manifest SHALL carry `class` `write_nonidempotent` for `create_issue`, `class` `read` for `count_comments`, `class` `write_idempotent` for `delete_comments` and `append_comment`, the two policies `youtrack.read` and `youtrack.write`, `pause_group` `[youtrack.read, youtrack.write]`, `identity.youtrack_login` `aegis-bot`, `gates.aegis_id_field` `open`, and no instance count

#### Scenario: Removed verb

- **GIVEN** the YouTrack effector is running
- **WHEN** a command `youtrack.delete_issue` arrives
- **THEN** it SHALL finish `failed` `invalid` `unknown_operation` and no request SHALL be sent

### Requirement: YTE-2 — The aegis marker formats

aegis SHALL mark an issue it creates only by the value of the custom field `Aegis ID` (YTE-19), never by a line in the description. The issue marker token SHALL be `aegis2i` followed by the 64 lowercase hex characters of the link hash (the v1 alert identity, LNK) followed by `e` and the decimal episode without leading zeros, for example `aegis2i3f2a…9be4e4868`; it SHALL consist only of ASCII letters and digits.

Every comment that aegis writes and must recognise later SHALL end with exactly one marker line, and the marker line SHALL be the last line of the text. The marker line SHALL have the form `Aegis-<Kind>-ID: <value>` where `<Kind>` is one of:
- `Enrichment` — enrichment comments, `<value>` as PRIM-16 defines (`v1:` keys), unchanged;
- `Comment` — every other aegis comment (command replies, closure notes, aggregated comments), `<value>` matching `^v2:[a-z0-9_]{1,24}:[A-Za-z0-9._-]{1,100}$` where the second field names the writing module or the aggregation key family.

Inside an own comment, each part added by `append_comment` (YTE-18) SHALL end with a part line `Aegis-Part-ID: <part>` (`<part>` matching the `Comment` value pattern) placed before the final marker line; a part line is never the last line. A text supplied to a write operation that contains any line that starts with `Aegis-` and contains `-ID:` before its first space, compared case-insensitively, SHALL be rejected `invalid` `marker_in_text` (PRIM-16, YTE-6, YTE-18). Every other module, including reconciliation (RCN-*) and ticketing (TKM-*), SHALL recognise aegis issues only through the `Aegis ID` field and aegis comments only through YTE-21, and SHALL read them only through the operations of YTE-1; there SHALL be no second marker format. The description of an issue created by aegis SHALL carry no marker line.

#### Scenario: Issue marker token

- **GIVEN** link hash `3f2a…9be4` (64 hex) and episode `4868`
- **WHEN** the issue marker is built
- **THEN** it SHALL be the `Aegis ID` field value `aegis2i3f2a…9be4e4868`, and the description SHALL NOT contain it

#### Scenario: Part line inside an appended comment

- **GIVEN** an own comment ending `Aegis-Comment-ID: v2:agg:yt_repeat-ITI-1` to which part `v2:agg:p3` was appended
- **WHEN** the comment text is read
- **THEN** the line `Aegis-Part-ID: v2:agg:p3` SHALL precede the last line, and the last line SHALL still be the `Aegis-Comment-ID` line

### Requirement: YTE-3 — Marker supplied by the caller

`create_issue` SHALL take the issue marker token in `args.marker`, and `comment` SHALL take `args.marker` and optional `args.marker_kind` (PRIM-16). The effector SHALL validate the token against YTE-2 (`invalid` `bad_marker`) and SHALL NOT derive it from `cmd_id` or `effect_key` (EFC-11). The marker SHALL be built from semantic values (link hash and episode for an issue; module, aggregation key and batch sequence for a comment) that do not change when any slot above the caller is re-armed.

#### Scenario: Re-armed creation keeps the marker

- **GIVEN** the ticket module's `create` slot timed out in generation 1 and is re-armed in generation 2
- **WHEN** the generation 2 command is built
- **THEN** its `cmd_id` SHALL differ and its `args.marker` SHALL equal generation 1's

### Requirement: YTE-4 — get_issue

`youtrack.get_issue` SHALL take `issue` (PRIM-14 pattern) and SHALL send `GET /api/issues/{issue}?fields=id,idReadable,summary,created,updated,resolved,reporter(login),project(shortName),customFields(name,value(name,login,text)),links(direction,linkType(name,sourceToTarget,targetToSource),issues(idReadable))`. `output` SHALL carry `issue`, `id`, `summary`, `resolved` (Unix ms or null, accepted only in the epoch-millisecond range of RV-17, otherwise `transient` `bad_answer`), `state` (the value name of the field named by `youtrack.state_field`, default `State`), `fields` (name → scalar value name, only fields listed in `youtrack.readable_fields`), `links` (list of `{type, direction, issue}`), `reporter_own` and `marker` (the `Aegis ID` field value when it is a valid issue marker token of YTE-2 and `reporter_own` is true, otherwise null). It SHALL NOT read or return the description text. A 404 SHALL be `output.outcome` `not_found`.

#### Scenario: Absent issue

- **GIVEN** issue `ITI-999999` does not exist
- **WHEN** `get_issue` is handled
- **THEN** the result SHALL be `ok` with `output.outcome` `not_found`

#### Scenario: Field set by a human

- **GIVEN** a human created `ITI-50` and typed a valid token into its `Aegis ID` field
- **WHEN** `get_issue` is handled
- **THEN** `reporter_own` SHALL be false and `marker` SHALL be null

### Requirement: YTE-5 — search_issues

`youtrack.search_issues` SHALL take exactly one of `marker` (an issue marker token) or `filter` (`{project, own_only, resolved, updated_since, summary_prefix}`), plus `limit` (1…500, default 100). It SHALL send `GET /api/issues?query=<q>&fields=id,idReadable,summary,created,resolved,reporter(login),project(shortName),customFields(name,value)&$top=100&$skip=<n>`, where `<q>` is built only by the effector from validated values: for `marker`, `project: <P> Aegis ID: <token>` (exact field match, YTE-19) over the project given in optional `project` together with every project named in `youtrack.projects` (or no project clause when both are empty), and for `filter` the clauses `project:`, `reporter: me`, `#Unresolved` or `#Resolved`, `updated: <date> .. Today` and `summary: "<prefix>"`, where `summary_prefix` SHALL match `^[A-Za-z0-9 _-]{1,40}$` (`invalid` `bad_args` otherwise); only these validated values SHALL be passed into the query. Paging SHALL stop at `limit` or after 5 pages; a full fifth page SHALL set `truncated: true`. Each item SHALL carry `issue`, `summary`, `created`, `resolved`, `own` and `marker` (YTE-4 rule), never the description. For a marker search `matches` SHALL hold only own items (`own: true`) whose `Aegis ID` value equals the token byte for byte; every other hit, including hits by other reporters and hits whose field differs, SHALL be counted in `ignored`. YTE-7 and YTE-8 use only `matches`. No match SHALL be `output.outcome` `empty`.

#### Scenario: Marker search finds the own issue

- **GIVEN** issue `ITI-12` was created by the own user with `Aegis ID` `aegis2i…e4868`
- **WHEN** `search_issues` with that marker is handled
- **THEN** `matches` SHALL contain exactly `ITI-12` with `own: true`

#### Scenario: Token quoted in a comment only

- **GIVEN** a human pasted the token into a comment of `ITI-40`, whose `Aegis ID` is empty
- **WHEN** the marker search is handled
- **THEN** `ITI-40` SHALL NOT be in `matches`

#### Scenario: Forged field by another user

- **GIVEN** a human created an issue whose `Aegis ID` holds a valid token
- **WHEN** it is found by a marker search
- **THEN** it SHALL NOT be in `matches`, because its reporter is not the own user, and it SHALL be counted in `ignored`

### Requirement: YTE-6 — create_issue arguments and request

`youtrack.create_issue` SHALL take `project` (short name matching `^[A-Z][A-Z0-9_]{0,19}$` and, when `youtrack.projects` is not empty, listed there; `invalid` `bad_project` otherwise), `summary` (1…255 characters of valid UTF-8, one line), `description` (at most 32 KiB, PRIM-16 text rules, no marker-like line of YTE-2, `invalid` `marker_in_text`), `marker` (YTE-3), and optional `fields` (name → value name, only names listed in `youtrack.writable_fields`, YTE-20) and `tags` (at most 5 names from `youtrack.allowed_tags`). The effector SHALL resolve the project id with the cache rule of YT-16 and SHALL send `POST /api/issues?fields=id,idReadable` with `{"project":{"id":<id>},"summary":…,"description":…,"customFields":[…, {"name":"Aegis ID","$type":"SimpleIssueCustomField","value":<marker>}]}`; the description SHALL be posted as given, without a marker line. `create_issue` SHALL be served only while the gate of YTE-19 is open for `project`; otherwise it SHALL finish `failed` `precondition` `create_gate_closed` before taking any lock, token or record. `output` SHALL carry `issue` (readable id), `id`, `reused` and `duplicates` (a list, normally empty).

#### Scenario: Field carries the marker

- **GIVEN** a `create_issue` command with description `http://am/x\n\nfiring  AegisRoute  since …` and a valid marker
- **WHEN** the issue is created
- **THEN** the request SHALL set custom field `Aegis ID` to the marker and the posted description SHALL equal the given description

#### Scenario: Project without the field

- **GIVEN** project `OPS` lacks the `Aegis ID` field, so its gate is closed (YTE-19)
- **WHEN** a `create_issue` for `OPS` is handled
- **THEN** it SHALL finish `failed` `precondition` `create_gate_closed`, and no lock, token, intent record, `sent` record or request SHALL be taken or sent

### Requirement: YTE-7 — create_issue duplicate protection

Before the create request, `create_issue` SHALL in this order:
1. take the lock `ytc.<sha256(marker)[0:40]>` (YTE-12), and then the tokens for the marker search and for the create, n = 2 on `youtrack.write` (RLM-3);
2. `Create` the intent record `mark.<sha256(marker)[0:40]>` in `aegis_effects` holding `{"v":1,"marker","cmd_id","project","created_at","issue":null}` (prefix `mark.`, IF-14, bucket TTL 7 d). If it exists:
   - for the same `cmd_id` (a redelivery after a crash or lock loss between this step and step 4) and `sent.<cmd_id>` is absent, continue with step 3;
   - for another `cmd_id` whose `issue` is set, finish `ok` with that issue and `reused: true` without a request;
   - for another `cmd_id` without an issue and with `done.<that cmd_id>` present, take the intent over by revision and continue with step 3 even if its `sent` record remains;
   - for another `cmd_id` without an issue, no `done.<that cmd_id>`, and with `sent.<that cmd_id>` present, handle the delivery as one that found `sent` (reconcile by field search after the grace and repeat only on a reliable miss, YTE-8), with that `sent` record's send time;
   - for another `cmd_id` without an issue, neither `done.<that cmd_id>` nor `sent.<that cmd_id>`, and a latest intent revision with a server timestamp more than 30 s old (`STR-5`), the record is orphaned: take it over by a revision-conditioned update setting the own `cmd_id` and `created_at`, and continue with step 3. If the latest revision is at most 30 s old, defer as a lock deferral (`YTE-12`);
3. search by marker in `args.project` (YTE-5, `project` set); an own match in `matches` SHALL finish `ok` with the oldest match, `reused: true` and the others in `duplicates`, and SHALL set `issue` in the intent record;
4. `Create` `sent.<cmd_id>` (PRIM-17) holding `target`, `op`, `project`, `marker` and the send time, and send the request.

After a 2xx answer it SHALL update the intent record with the issue id by revision (best effort) and finish under EFC-6. A definite 4xx answer SHALL follow `PRIM-17`. On a first-send HTTP 429 the sender SHALL attempt revision-conditioned removal of both its intent and `sent` record. On a repeat HTTP 429 it SHALL retain the intent, restore the previous `sent` state by revision and defer so reconciliation can continue. For one marker at most one create request SHALL be sent by all instances and all `cmd_id`s together, except after a definite rejection that removed both records or a repeat after a reliable miss under YTE-8.

#### Scenario: Two commands with one marker on two instances

- **GIVEN** commands `c1` and `c2` carry the same marker and arrive at instances A and B at once
- **WHEN** both handle them
- **THEN** one SHALL create the intent record and send the request, the other SHALL find the record and SHALL NOT send a create request, and it SHALL finish `ok` `reused: true` once the issue is visible; it SHALL never finish `uncertain`

#### Scenario: Orphaned intent record

- **GIVEN** instance A created `mark.<h>` for `c1` and crashed before `sent.c1`, 40 s ago
- **WHEN** command `c2` with the same marker is handled
- **THEN** it SHALL find no `sent.c1`, take `mark.<h>` over by revision, search, and create the issue if the search misses

#### Scenario: Issue already exists after a re-arm days later

- **GIVEN** the intent record has expired with the 7-day bucket TTL and an own issue with that `Aegis ID` exists
- **WHEN** a new `create_issue` with that marker is handled
- **THEN** the search of step 3 SHALL find it and no create request SHALL be sent

### Requirement: YTE-8 — Lost create answer: field search and repeat on a reliable miss

A create request whose answer was lost, timed out or was 5xx SHALL be handled under PRIM-17 and YTE-22: no second create while the outcome is open; after the reconcile grace `youtrack.create_grace` (the index lag value of YTE-19, default 60 s, configurable 10…300 s) the effector SHALL search by marker in the stored `project` (YTE-5), taking one `youtrack.write` token per search request (RLM-3). One or more own matches SHALL finish `ok` with the oldest, `reused: true`, the rest in `duplicates`, and SHALL set `issue` in the intent record. A miss SHALL negatively acknowledge once more after a second grace of the same length; a second miss is a reliable miss: the effector SHALL then repeat the create with the same marker under the repeat rule of PRIM-17 (same intent record, `sent.<cmd_id>` updated by revision with the next `send_seq`, lock and tokens taken again), and the search cycle restarts after that send. A truncated search SHALL negatively acknowledge as `transient` `list_truncated` and SHALL NOT count as a miss. A repeat rejected with HTTP 429 SHALL defer and retain reconciliation state under `YTE-7` and `PRIM-17`. The command SHALL end only with one final result: `ok` when the issue is found or created, a definite rejection of a repeated create under PRIM-3, or, after `youtrack.repeat_max` repeats (default 3, 0…10) each followed by a reliable miss, `failed` `permanent` `write_not_confirmed`; it SHALL never finish `uncertain`.

#### Scenario: Lost answer, issue stored

- **GIVEN** the create request timed out and the issue `ITI-77` was created
- **WHEN** the command is redelivered after the grace
- **THEN** the search SHALL find `ITI-77`, the result SHALL be `ok` with `issue` `ITI-77` and `reused: true`, and no create request SHALL be sent

#### Scenario: Lost answer, nothing visible twice

- **GIVEN** the create request timed out and two field searches after the verified index lag find nothing
- **WHEN** the second search misses
- **THEN** the effector SHALL send the create once more with the same marker and `send_seq` 2, publish no result yet, and no caller SHALL receive `uncertain`

#### Scenario: Repeat budget used up

- **GIVEN** `youtrack.repeat_max` 3 and the fourth send of one command was again followed by two misses
- **WHEN** the reconcile delivery handles the second miss
- **THEN** the command SHALL finish `failed` `permanent` `write_not_confirmed`, and the intent record SHALL be kept until its TTL so that a later command with the marker searches before it creates

### Requirement: YTE-9 — update_fields

`youtrack.update_fields` SHALL take `issue` and `fields` (1…10 entries, names in `youtrack.writable_fields`, value names as text, or null to clear). Each attempt SHALL first read the fields (as YTE-4). On the first attempt the effector SHALL `Create` the pre-read record `pre.<cmd_id>` in `aegis_effects` (prefix `pre.`, IF-14, bucket TTL 7 d) holding `target`, `op`, `issue` and the pre-read values of the named fields (no text beyond value names); a later attempt SHALL read that record instead of creating it. Then, per field: a current value equal to the requested one needs nothing; a current value equal to the stored pre-read value needs a write; any other current value means a concurrent change and SHALL finish `failed` `precondition` `concurrent_change` without a write. When no field needs a write it SHALL finish `ok` with `changed` listing the fields that differ from the pre-read values (empty when none) and `reused: true` when that list is not empty. Otherwise it SHALL send `POST /api/issues/{issue}?fields=id` with only the fields that need a write. A lost, timed-out or 5xx answer SHALL be `transient` (EFC-8); the next attempt repeats this procedure, so a write is repeated only while the field still holds the pre-read value. `sent.<cmd_id>` SHALL NOT be created (YTE-1). `pre.<cmd_id>` SHALL be deleted by revision after `done.<cmd_id>`, best effort, and otherwise expires with the bucket TTL. A value name unknown to the field SHALL be `permanent` `http_4xx`.

#### Scenario: Human change after a lost answer

- **GIVEN** `update_fields` `Priority: Major` read `Normal`, stored it in `pre.c1`, and its write answer was lost without the write being applied, and a human then set `Priority` to `Critical`
- **WHEN** the next attempt reads `Critical`
- **THEN** it SHALL finish `failed` `precondition` `concurrent_change` and no write SHALL be sent

#### Scenario: Nothing to change

- **GIVEN** `Priority` already is `Major`
- **WHEN** `update_fields` with `Priority: Major` is handled
- **THEN** no write SHALL be sent and `output.changed` SHALL be empty

### Requirement: YTE-10 — set_state

`youtrack.set_state` SHALL take `issue`, `state` (a value name in `youtrack.allowed_states`) and optional `only_if` (list of current state names). It SHALL read the state first; equal to `state` finishes `ok` `changed: false`; a current state not in a given `only_if` SHALL finish `failed` `precondition` `state_mismatch` with the current state in `error.message` (PRIM-2 allows no other data outcome than `ok`, `empty`, `not_found`). `only_if` SHALL be evaluated on every attempt against the state read by that attempt. Otherwise it SHALL write the state field as YTE-9, with the same pre-read record and concurrent-change rule. A workflow rule that rejects the change (400 or 422) SHALL be `permanent` `http_4xx`.

#### Scenario: Close only when still open

- **GIVEN** issue `ITI-5` is in state `Fixed` and the command carries `state: Done`, `only_if: [Open, In Progress]`
- **WHEN** it is handled
- **THEN** it SHALL finish `failed` `precondition` `state_mismatch` and no write SHALL be sent

### Requirement: YTE-11 — link_issues

`youtrack.link_issues` SHALL take `issue`, `other` and `link_type` (a name in `youtrack.allowed_link_types`) and `direction` (`outward`, `inward` or `both`). It SHALL read the links (YTE-4); an existing link of that type and direction to `other` finishes `ok` `changed: false`; otherwise it SHALL resolve the link type id (cached after success) and send `POST /api/issues/{issue}/links/{typeId}{s|t}/issues?fields=id` with `{"idReadable":<other>}` (the suffix `s` for outward or both, `t` for inward), with the pre-read record of YTE-9 holding the presence of that link; a later attempt that finds the link present finishes `ok` `changed: true` `reused: true`. A 404 for `other` SHALL be `precondition` `issue_not_found`.

#### Scenario: Link already present

- **GIVEN** `ITI-1` already relates to `ITI-2`
- **WHEN** `link_issues` `ITI-1` → `ITI-2` `Relates` is handled
- **THEN** no write SHALL be sent and `output.changed` SHALL be false

### Requirement: YTE-12 — Rate keys and the cross-instance issue lock

The YouTrack effector SHALL use limiter key `youtrack.read` for reads and `youtrack.write` for writes (defaults rate 5/s burst 10 and rate 2/s burst 4, RLM-1), each shared by all instances; a write SHALL take a `youtrack.write` token, not also a read token, for its own pre-reads. Sizing: the measured v1 load is about one comment per webhook (3,547 comments for 3,550 webhooks per day, about 150 per hour, 0.04/s); a write costs at most 2 tokens (pre-read or list plus the write, YTE-7 step 1), so the default `youtrack.write` rate leaves a factor of about 25 over the daily mean and absorbs a burst of 4 at once and 120 writes per minute during a storm; the aggregation logic of the modules (AGG-*, configurable; it may append to one comment through `append_comment`, YTE-18) bounds repeat comments per issue, so a storm grows the write rate with the number of issues, not of webhooks. Commands beyond the rate wait under RLM-5 and RLM-8 (waiting signal on `aegis.wait.<caller type>`, EFC-17). Because every effector target runs as several instances (EFR-24), writes to one issue SHALL be serialised across all instances by the lock record `yt.<issue>`, and `create_issue` for one marker by the lock record `ytc.<sha256(marker)[0:40]>` (marker only), both in KV bucket `aegis_locks` (prefixes `yt.` and `ytc.`, IF-14, bucket TTL 60 s). A lock SHALL be taken before any token (YTE-1): created with create-only, holding the instance id, `cmd_id` and the time of the last renewal; renewed by revision-conditioned update every 10 s while held; released by revision-conditioned delete after `done.<cmd_id>` or a negative acknowledgement. Another instance MAY take a lock over only when its last renewal is older than 30 s, and only by a revision-conditioned update of the stale entry it read; a failed update means another instance took it (the bucket TTL of 60 s also removes stale locks). A renewal that fails on a wrong revision means the lock is lost: if `sent.<cmd_id>` does not exist yet the delivery SHALL abort before creating it and defer as a lock deferral; if it exists the delivery SHALL continue under PRIM-17 and SHALL NOT release the lock. Every upstream call made while holding a lock SHALL have a call bound of at most 20 s (PRIM-13), and the manifest SHALL be rejected at load when a lock-holding operation declares a larger attempt call bound, so that the takeover threshold exceeds one call plus one renewal. A delivery that cannot take the lock within 2 s SHALL be negatively acknowledged with a delay of 2…5 s as a lock deferral under RLM-6 and SHALL NOT create `sent.<cmd_id>`. A lock deferral SHALL be counted in `lock_count` of `defer.<cmd_id>` (RLM-6) and SHALL NOT count as an attempt; the consumer's `MaxDeliver` is `max_attempts + 3 × (1 + repeat_max) + defer_max + lock_max` (EFC-5), and a delivery whose `lock_count` reached `lock_max` (RLM-6) SHALL finish `failed` `transient` `lock_busy`. `delete_comments` and `append_comment` SHALL take the `yt.<issue>` lock like every other write to the issue. A repeat of a write under PRIM-17 SHALL take the lock and tokens again before it is sent. This replaces the in-instance per-issue serialisation of PRIM-13 for the YouTrack effector.

#### Scenario: Same-issue comments on two instances

- **GIVEN** two `youtrack.comment` commands for `ITI-1` with different markers reach instances A and B at once
- **WHEN** both handle them
- **THEN** only the holder of `yt.ITI-1` SHALL list and post; the other SHALL defer and list after the lock is released, so the cap check of PRIM-16 counts the first comment

#### Scenario: Lock deferrals are not attempts

- **GIVEN** a `youtrack.comment` with `max_attempts` 3 was deferred twice on `yt.ITI-1` and once by the limiter
- **WHEN** it is delivered the fourth time and the lock is free
- **THEN** `defer.<cmd_id>` SHALL hold `lock_count` 2 and `count` 1, and the delivery SHALL be attempt 1

### Requirement: YTE-13 — Own identity for loop guards

Every list and read output that carries comments or issues SHALL carry `own` (author or reporter equals the own login, PRIM-14). The effector SHALL publish its own login in its manifest (REG-3 `identity`) as `identity.youtrack_login`, so that the commands module (CMD-*) can ignore aegis's own comments in YouTrack hooks without calling YouTrack; the full own-comment test is YTE-21.

#### Scenario: Own login in the manifest

- **GIVEN** the effector resolved its login `aegis-bot`
- **WHEN** it registers or renews its manifest
- **THEN** the manifest SHALL carry `identity.youtrack_login` `aegis-bot`; while the login is unknown write operations SHALL be `transient` `own_user_unknown` (PRIM-14)

### Requirement: YTE-14 — New codes

The YouTrack effector SHALL add these codes to PRIM-3: `state_mismatch`, `concurrent_change`, `not_own_comment` (YTE-17, YTE-18), `comment_full` (YTE-18) and `create_gate_closed` (YTE-6, YTE-19) (class `precondition`); `bad_project`, `bad_summary`, `bad_field`, `bad_state`, `bad_link_type`, `bad_tag`, `bad_part` (class `invalid`); `lock_busy` (class `transient`, used when a lock deferral cannot be recorded or `lock_max` is reached); `write_not_confirmed` (class `permanent`, YTE-22). The YouTrack effector SHALL NOT produce class `uncertain`. `duplicates` non-empty in a `create_issue` result SHALL be logged `duplicate_issues` with the issue ids and marker hash, and SHALL be counted by a metric.

#### Scenario: Field not writable

- **GIVEN** `youtrack.writable_fields` does not list `Assignee`
- **WHEN** `update_fields` with `Assignee` is validated
- **THEN** the result SHALL be `failed` `invalid` `bad_field` and no request SHALL be sent

### Requirement: YTE-16 — count_comments

`youtrack.count_comments` SHALL take `issue` and optional `marker_kind` (`Enrichment` or `Comment`) and `marker_prefix` (matching `^v[12]:[a-z0-9_]{1,24}:[A-Za-z0-9._-]{0,100}$`). It SHALL list the comments as PRIM-14 does and SHALL return `total` (non-deleted comments), `own` (non-deleted own comments under YTE-21), and `items`, the own comments that match the given kind and prefix, oldest first, each as `{comment_id, marker_kind, marker, parts, created, updated, size}` where `parts` is the number of part lines (YTE-2) and `size` the text length in bytes; it SHALL NOT return comment text. A truncated list SHALL set `truncated: true`; a 404 SHALL be `output.outcome` `not_found`. This is the read a module uses to decide its aggregation (which comment to keep appending to, which to delete); the effector SHALL NOT decide it.

#### Scenario: Module asks how many comments there are

- **GIVEN** `ITI-1` has 7 comments, 5 of them own with `Aegis-Comment-ID: v2:agg:…` markers
- **WHEN** `count_comments` with `marker_kind` `Comment` and `marker_prefix` `v2:agg:` is handled
- **THEN** `output` SHALL carry `total` 7, `own` 5 and five `items` with their ids and markers, and no comment text

### Requirement: YTE-17 — delete_comments

`youtrack.delete_comments` SHALL take `issue` and `comment_ids` (1…50 ids). Each attempt SHALL first list the comments (PRIM-14); every listed id SHALL be an own comment under YTE-21, otherwise the whole command SHALL finish `failed` `precondition` `not_own_comment` naming the first such id, without a request. An id that is absent or already deleted SHALL count as deleted. For each remaining id the effector SHALL send `DELETE /api/issues/{issue}/comments/{id}`, taking one `youtrack.write` token per request under the `yt.<issue>` lock (YTE-12). A lost, timed-out or 5xx answer SHALL be `transient` (EFC-8); the next attempt repeats this procedure, which is safe because a deleted comment reads as absent. `output` SHALL carry `deleted` and `already_absent` (lists of ids).

#### Scenario: Delete after a lost answer

- **GIVEN** `delete_comments` for `[c1, c2]` deleted `c1`, and the answer for `c2` was lost after `c2` was deleted
- **WHEN** the next attempt lists the comments
- **THEN** it SHALL send no request and SHALL finish `ok` with `already_absent` containing `c2`

#### Scenario: Human comment refused

- **GIVEN** comment `c9` of `ITI-1` was written by a human
- **WHEN** `delete_comments` names `c9`
- **THEN** it SHALL finish `failed` `precondition` `not_own_comment` and no comment SHALL be deleted

### Requirement: YTE-18 — append_comment

`youtrack.append_comment` SHALL take `issue`, `comment_id`, `text` (PRIM-16 text rules, no marker-like line, `invalid` `marker_in_text`) and `part` (the part marker of YTE-2, `invalid` `bad_part` otherwise). Each attempt SHALL read the comment (`GET /api/issues/{issue}/comments/{id}?fields=id,text,deleted,updated,author(login)`). A comment that is absent or deleted SHALL finish `failed` `precondition` `issue_not_found`; a comment that is not own under YTE-21 SHALL finish `failed` `precondition` `not_own_comment`. When the text already contains the line `Aegis-Part-ID: <part>` it SHALL finish `ok` with `reused: true`. When the new text would exceed 16 KiB it SHALL finish `failed` `precondition` `comment_full` without a request, so that the module starts a new comment. Otherwise it SHALL `Create` or read the pre-read record `pre.<cmd_id>` (YTE-9) holding the comment's `updated` value, and SHALL finish `failed` `precondition` `concurrent_change` without a write when the comment's `updated` differs from that stored value and the part line is absent. It SHALL then send `POST /api/issues/{issue}/comments/{id}?fields=id,updated` with the text formed by the old text without its last marker line, a blank line, `text`, the line `Aegis-Part-ID: <part>`, and the unchanged last marker line. A lost, timed-out or 5xx answer SHALL be `transient`; the next attempt repeats this procedure. The module SHALL keep the target comment id and the property "append, do not write a new comment" in its own state; the effector keeps none.

#### Scenario: Append after a lost answer

- **GIVEN** an append of part `v2:agg:p4` to `c3` was applied but its answer was lost
- **WHEN** the next attempt reads `c3`
- **THEN** it SHALL find the line `Aegis-Part-ID: v2:agg:p4` and finish `ok` with `reused: true` without a write

#### Scenario: Comment full

- **GIVEN** `c3` holds 15.9 KiB and the new part is 300 bytes
- **WHEN** `append_comment` is handled
- **THEN** it SHALL finish `failed` `precondition` `comment_full` and no request SHALL be sent

### Requirement: YTE-19 — The Aegis ID field and the create gate

Every project that aegis writes to (`youtrack.projects`, and the project of every `create_issue`) SHALL have the custom field `Aegis ID` of type string attached; this is a deployment precondition. The preflight (PRIM-20) SHALL check per project that the field is attached (`GET /api/admin/projects/{id}/customFields?fields=field(name)`) and SHALL publish `gates.aegis_id_field` `open` exactly while the field is attached in every configured project; no probe result and no other setting SHALL gate `create_issue`; for a project not in `youtrack.projects` the field check SHALL be made at the first `create_issue` for it and cached for one preflight interval. The index lag is a value, not a gate: `youtrack.create_grace` (default 60 s, a conservative value; range 10…300 s) is the reconcile grace of YTE-8, and the rollout probe P-2 (`probes.md`) measures the lag of the exact query `Aegis ID: <token>` and tunes `youtrack.create_grace` to at least that lag. There SHALL be no `youtrack.index_lag_verified` key. The field SHALL be set only by `create_issue`; `update_fields` SHALL reject it `invalid` `bad_field`. A full-text search of the description is not used for markers.

#### Scenario: Field missing in one project

- **GIVEN** `youtrack.projects` is `[ITI, OPS]` and `OPS` lacks `Aegis ID`
- **WHEN** the preflight completes
- **THEN** `gates.aegis_id_field` SHALL be `closed`, `create_issue` for any project SHALL finish `precondition` `create_gate_closed`, and other operations SHALL stay open

#### Scenario: Grace default used

- **GIVEN** the field is attached everywhere and `youtrack.create_grace` is not configured (P-2 not yet read)
- **WHEN** the preflight completes and a `create_issue` answer is lost
- **THEN** `gates.aegis_id_field` SHALL be `open` and the effector SHALL search by marker only after the default grace of 60 s

### Requirement: YTE-20 — What aegis may write

The effector SHALL write only what its settings list: `youtrack.allowed_states` (default `[Done, Duplicate]`), `youtrack.allowed_link_types` (default `[Relates, duplicates]`, each matched against a link type name or its directed name, the directed name fixing the direction), `youtrack.writable_fields` (default empty) and `youtrack.allowed_tags` (default empty). Every other state, link type, field or tag in a command SHALL finish `failed` `invalid` (`bad_state`, `bad_link_type`, `bad_field`, `bad_tag`) without a request. The defaults serve the closure commands `close` (state `Done`) and `relink` (state `Duplicate` and link `duplicates` to the other ticket).

#### Scenario: State not listed

- **GIVEN** default settings
- **WHEN** `set_state` with `state: Fixed` is validated
- **THEN** it SHALL finish `failed` `invalid` `bad_state` and no request SHALL be sent

#### Scenario: Relink writes the duplicates link

- **GIVEN** default settings
- **WHEN** `link_issues` `ITI-5` → `ITI-3` with `link_type: duplicates` is handled
- **THEN** it SHALL create the outward `duplicates` link of the Duplicate link type from `ITI-5` to `ITI-3`

### Requirement: YTE-21 — Own comment recognition

A comment SHALL count as aegis's own only when both hold: its author login equals the effector's own login (PRIM-14, YTE-13), and its last line is a valid marker line of YTE-2 (`Aegis-Enrichment-ID` or `Aegis-Comment-ID`). A comment by the own user without that last line, or with the marker line elsewhere, SHALL NOT count as own for `comment` reuse, `count_comments`, `delete_comments` or `append_comment`, and SHALL be reported `own: false` with `marker: null`. A comment whose last line is a marker line but whose author is another user SHALL NOT count.

#### Scenario: Forged marker by another user

- **GIVEN** a human comment that ends with `Aegis-Comment-ID: v2:cmd:x`
- **WHEN** `count_comments` is handled
- **THEN** that comment SHALL NOT be in `items` and SHALL NOT count in `own`

#### Scenario: Marker line moved by an edit

- **GIVEN** a human edited an own comment and added a line after its marker line
- **WHEN** `append_comment` targets it
- **THEN** it SHALL finish `failed` `precondition` `not_own_comment`

### Requirement: YTE-22 — Eventual outcome of every YouTrack write

For every write it accepts (`create_issue`, `comment`, `attach`, `update_fields`, `set_state`, `link_issues`, `delete_comments`, `append_comment`) the YouTrack effector SHALL own the outcome under EFC-18: the caller publishes the command and does not reconcile; the effector checks YouTrack after the operation's verified lag, repeats the write with the same marker or identity only on a reliable "not found", and publishes exactly one final result. A "not found" is reliable when it comes from a direct read (comment list, attachment list, issue read: immediately after the grace) or, for `create_issue`, from two exact `Aegis ID` searches each made at least `youtrack.create_grace` after the send (YTE-8). The final result SHALL be `ok`, a definite rejection under PRIM-3, or `failed` `permanent` `write_not_confirmed` after `youtrack.repeat_max` repeats; it SHALL never be `uncertain`. There is no release or retry request for a create: a new ticket for an episode is only the manual `recreate` command of the ticketing module, which re-arms creation with the same marker, so the effector first searches by it (owner Q-2941).

#### Scenario: Comment lost and not stored

- **GIVEN** a `comment` post timed out and nothing was stored
- **WHEN** the reconcile delivery lists the comments after the grace and finds no own comment with the marker
- **THEN** the effector SHALL post the comment again with the same marker and finish `ok` after the next list confirms it

#### Scenario: Caller sees one result

- **GIVEN** a `create_issue` that needed one repeat
- **WHEN** the issue is created
- **THEN** the caller SHALL receive exactly one result, `ok`, and no intermediate result
