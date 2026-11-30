# Owner questions — add-aegis-v2 (edition 2: all closed)

Edition 1 listed the owner's decisions in twelve blocks (B-1 … B-12), each with a default. The owner has answered all of
them (`owner-answers.md`). Every item below is **closed**. It quotes the owner's words verbatim (Russian, as written),
then states the decision and the requirement ids that carry it. Where the owner's words and an older "default" differ,
the owner's words win. Items the owner moved out of this change are listed under **Out of scope (TODO)** at the end.
Facts that can be checked read-only are in `probes.md`.

## B-1 — Commands

**B-1.1 Verb list (Q-2896) — closed.**

> ну по идее это все условия закрытия
> те через done закрыть и через duplicate закрыть
> через ui удобнее, но ок, давай добавим (через tg будет работать)
> rate_reset — снять паузу лимитера. Сейчас это процедура оператора: удалить ключ rl.<key>.
> это скорее эфектор специфично, не тикет - так что точно нет

Decision: the verbs are `help`, `status`, `refresh`, `snooze <dur>`, `unsnooze`, `check [<scope>] [--force]`,
`recreate`, `close` and `relink <ticket>`. `close` closes the ticket as `Done`. `relink` closes it as `Duplicate` of
another ticket and writes the `duplicates` link. Both are closure conditions. They reach the closure module as a
synthetic resolution with source `command`. `relink` also sends a new `relink` signal to the link. There is no
`rate_reset`: a limiter pause is effector-specific and is cleared by the operator procedure. The Telegram path the
owner mentions is out of scope (TODO below).
Ids: CMD-5, CMD-9, CMD-12, CMD-16, CMD-17, CMD-18; LNM-9, LNM-11, LNM-14, LNK-6; CLM-6, CLM-15, CLM-16, RV-15; TKM-10,
TKM-18; YTE-10, YTE-11, YTE-20; RLM-7, RLM-12.

**B-1.2 Rights (Q-2897) — closed.**

> да

Decision: each verb has its own allowlist of YouTrack logins in the settings. `help` and `status` default to `*`, which
means anyone who can write to the ticket. `refresh`, `snooze`, `unsnooze`, `check`, `close` and `relink` use an
explicit list. `recreate` has an empty list. Rights are checked before any read or reply. `check --force` uses the
same `check` list. Rights apply to YouTrack only.
Ids: CMD-6, CMD-15, CMD-19, RCN-8.

**B-1.3 Unknown verb, denied author (Q-2898) — closed.**

> везде молчать

> везде молчать для youtrack
> (для tg нужна будет тонкие права и их настрока - так что это в todo)

Decision: in YouTrack, an unknown verb, a bad argument and a denied author all get silence: no usage reply and no
denial comment. The attempt is only logged and counted in a metric. `reply_unknown` and `reply_denied` are removed
from the settings, and loading fails if either is present. Telegram rights are in the TODO.
Ids: CMD-5, CMD-6, CMD-10, CMD-14, CMD-15; OBS-10 (operator-verb counter includes denied and unknown).

**B-1.4 Telegram ticket binding — moved to Out of scope (TODO).** See the Q-2898 quote above: Telegram rights and
binding go to the Telegram TODO. CMD-13 states that Telegram is out of this change.

**B-1.5 Edited comments (Q-2899) — closed.**

> нет

> отредактированный комментарий не выполняется повторно
> задавай вопросы так, чтобы ответ был однозначен

Decision: an edited comment does not run its command again. A corrected command needs a new comment. An edit is
dropped as `already_started`, or as `stale` once the record has expired.
Ids: CMD-2, CMD-20; ING-4.

## B-2 — Reconciliation (`check`) and the eventual outcome of writes

**B-2.1 What reconciliation may repair (Q-2901) — closed.**

> давай, учитывая что она check, относится к ней как проверки и починке
> check без параметров - проверка (не только потеряшек)
> check c --force - правка

**B-2.1a Scope of `check --force` (Q-2902) — closed.**

> да

Decision: `/aegis check` without parameters is a report-only check of all categories, not only of lost items. Cron
runs it, and so does host start when the setting enables it. `/aegis check --force` repairs all five categories:
`sent_no_done`, `link_no_ticket`, `marked_no_link`, `state_mismatch` and `ticket_unbound`. Each category has its own
repair action. There is no global `repair_enabled` setting and no category allowlist, and loading fails if either is
present. Rights come from the `check` allowlist.
Ids: CMD-4, CMD-12, CMD-19; RCN-1, RCN-2, RCN-6, RCN-8, RCN-9, RCN-12, RCN-13, RCN-14, RCN-15, RCN-16, RCN-17;
TKM-4, TKM-15; YT-12.

**B-2.2 Uncertain writes (Q-2903 / Q-2904) — closed.**

> не совсем понял почему это так
> yt это эффектор
> с очередью, возможностью проверить создание и найти свежесозданный тикет с нужными нам полями и description
> мы хотим иметь "гарантированную в итоге" очередь
> поэтому кинули в очередь и на этом забыли о действии
> как эффектор реально получит данные о фиксации в yt - отпишет событие

> это касается и комментариев, и создания, и остальных действий

Decision: the effector owns the eventual outcome of every write it accepts: create, comment, attach, update_fields,
set_state, link_issues, delete_comments and append_comment. The caller publishes and forgets. After the verified index
lag, the effector reconciles by an exact `Aegis ID` search. It repeats the write with the same marker only after a
reliable "not found" (up to `youtrack.repeat_max`, default 3). Then it publishes exactly one final event: `ok`, a
definite rejection, or `failed permanent write_not_confirmed`. No `uncertain` result reaches a caller. The release of
an unreconciled create (`release_uncertain`, the old YTE-15) is deleted. `recreate` is only a manual lever, and it
re-arms the create with the same marker, so the effector first searches by that marker (Q-2941). The ticket states are `creating`, `attaching`, `open`, `failed` and `closed`; there is no
`confirming` state and no `failed_create`.
Ids: EFC-1, EFC-5, EFC-6, EFC-18; PRIM-3, PRIM-16, PRIM-17; YTE-7, YTE-8, YTE-14, YTE-22 (YTE-15 deleted); SCH-6;
RLM-6, RLM-12; REG-3; TKM-1, TKM-2, TKM-3, TKM-8, TKM-13, TKM-15; YT-11, YT-12, YT-13; AGG-5, AGG-7, AGG-10; GRL-13,
GRL-14; CMD-10, CMD-16.

## B-3 — Merging repeat comments (Q-2905) — closed

> безусловно это должно настраиваться и это тоже безусловно логика внутри модулей, не yt
> в эффекторе yt должен быть механизим "запроси количество комментариев" (те двухстороннее общение с yt) чтобы модуль мог спросить эффектор "сколько у нас там комментариев" и мог сказать в результате ответа "удали комментарии с id такими-то и начни дописывать в комментарий такой-то"
> и в модуле возможность сохранить свойство "дописывай, а не пиши новый комменарий" - чтобы это значение могло пережить
> скорее всего тоже через очередь, хотя пока у нас kv в nats - не сильно важно
>
> возможно ты не правильно меня понял - я говорил одновременно про агрегацию и про 429 - но гарантированная доставка это про эффектор, а про агрегацию и ее логику - это про модуль

Decision: aggregation is configurable logic in the modules, not in the YouTrack effector. The effector offers two-way
operations. `count_comments` returns totals plus the own comment ids, markers, part counts and sizes. `delete_comments`
deletes own comments only. `append_comment` adds a part to a given own comment and answers `comment_full` at 16 KiB.
The aggregating module stores the durable property "append, do not write new" with the target comment id in its own
KV record, and has a fallback for when the target is lost. Guaranteed delivery and 429 handling stay in the effector.
Telegram notification merging (`tg_notify`) is gone.
Ids: AGG-1, AGG-5, AGG-9, AGG-11, AGG-12; YTE-1, YTE-12, YTE-16, YTE-17, YTE-18, YTE-21; TKM-12, TKM-17; RLM-1.

## B-4 — Membership and closed-record retention (Q-2906, Q-2907, Q-2908) — closed

Q-2906, on the two options shown (TTL from write; compaction at close after the v1 cutover):

> давай так и сделаем

Q-2907 (both together?):

> да

Q-2908 (TTL value):

> 120

Decision: both mechanisms apply. Every membership key gets a per-key TTL of 120 days from its write, and a replay does
not extend it. After the v1 cutover and cleanup (MIG-7), and outside the 7-day rollback window, the membership of a
closed episode is compacted into one summary record. Compaction stays off until then. A one-off compaction runs at
MIG-7. Closed `link.<H>` and `tkr.*` records have no expiry, and the membership TTL bounds their history.
Ids: LNM-1, LNM-5, LNM-16; STR-7, STR-8, STR-9, IF-14; MIG-7, MIG-3; TKM-1.

## B-5 — Definitions and settings changes (Q-2909) — closed

> да

Decision: definitions and settings change by a rolling restart of hosts, and there is no hot reload. Effectors are
added at runtime by starting them: they register before the callers roll out.
Ids: HST-4, IF-18, MIG-10; REG-3, REG-5.

## B-6 — Rollback window (Q-2910) — closed

> да

Decision: the rollback window is 7 days, counted from the end of the controlled run. Cleanup (MIG-7) and membership
compaction start only after it. Rollback is not offered once cleanup has begun.
Ids: MIG-7, MIG-8, STR-9.

## B-7 — Telegram exposure and delivery — moved to Out of scope (TODO)

Telegram «exactly once» (reply to S-2903):

> в смысле? сообщение либо отправлено либо нет - у него есть статус, мы ему верим
> если мы упали процессом эффектора - у нас есть возможность прочитать чат и посмотреть, что мы уже отправляли и о чем еще не написали

Telegram reading channel (reply to S-2904):

> значит не бот, а приложение
> https://proglib.io/p/pishem-prostoy-grabber-dlya-telegram-chatov-na-python-2019-11-06

> значит можно

Decision: Telegram leaves this change entirely. The future Telegram effector reads the chat as an application (a user
client), so the effector-owned guarantee can apply to Telegram too. This is recorded in the TODO and is not specified
here. The telegram-effector capability (TGE-*) is deleted from the change.
Ids: CMD-13 (Telegram out), ING-2 (no Telegram route), IF-18.

## B-8 — YouTrack

**B-8.1 / B-8.2 Marker (Q-2911) — closed.**

> > настраиваемом поле Aegis ID.
>
> вот так

Decision: the issue marker lives in the custom string field `Aegis ID`. It is searched by the exact query
`Aegis ID: <token>` and is not written as a description line. The field is mandatory in every project aegis writes
to. The gate `gates.aegis_id_field` (replaces `gates.marker_search`) opens exactly when the field is present everywhere;
the index lag only tunes `youtrack.create_grace`. Only `create_issue` may set the field.
Ids: YTE-2, YTE-4, YTE-5, YTE-6, YTE-19; PRIM-20; RCN-5; MIG-9; CMD-3.

**B-8.1a Comment markers (Q-2912) — closed.**

> да

Decision: an aegis comment counts as its own only when its author is the aegis token user AND its last line is a
visible marker line.
Ids: YTE-13, YTE-21; PRIM-16; CMD-3; AGG-12.

**B-8.3 Writable fields, states, link types (Q-2913) — closed.**

> да

Decision: aegis writes only what the settings list. The defaults are `allowed_states` `[Done, Duplicate]` and
`allowed_link_types` `[Relates, duplicates]`, where the directed name fixes the direction. `writable_fields` and
`allowed_tags` are empty. `close.state`, `relink.state` and `relink.link_type` must be values from these lists, or
loading fails.
Ids: YTE-9, YTE-10, YTE-11, YTE-20; CMD-15; CLM-16.

## B-9 — Limiter store unavailable (Q-2914) — closed

> юа

> да

Decision: while `aegis_rate` is unavailable, each instance runs at a reduced local rate of `rate / N`, and "we are
waiting" signals continue. A 429 is handled inside the effector and is never returned to the caller while it can still
wait.
Ids: RLM-7, RLM-10, RLM-11; REG-5.

## B-10 — What «проверить связи» checks (Q-2915) — closed

> да

Decision: «проверить связи» means the chain alert → link by `alertname` → open episode → ticket. There are no
relations between links. `status` reports only this chain.
Ids: LNM-15, CMD-8, LNM-2.

## B-11 — Snooze and polling (Q-2916) — closed

> > Контекст. Модуль ticket периодически опрашивает YouTrack: не закрыт ли тикет. Это запасной путь закрытия на случай, если хук YouTrack потерялся.
>
> это по идее должен делать CEL-код с настраиваемой логикой
> раз в час нессмотря на snooze

Decision: the ticket state poll is CEL logic of the ticket module, configured by `poll.every` (default 1 h) and
`poll.when`. It continues during `snooze`. A detected resolution closes through the synthetic-resolution path.
Ids: TKM-9, TKM-12, TKM-17, TKM-19; RV-19.

## B-12 — Storage

**B-12.1 Reports / PostgreSQL (Q-2917) — closed.**

> переход на postgresql вместо kv сильно сбавит нам скорость? что еще сломается если мы уйдет с kv?

> оставляем nats, postgresql не добавляем в версию, только в todo как еще один слой помимо kv

Decision: v2 keeps NATS for everything and adds no PostgreSQL. PostgreSQL as an extra read layer beside KV is in the
TODO.
Ids: IF-14, RCN-6, RCN-7.

**B-12.2 Retention (Q-2918) — closed.**

> да

Decision: the `AEGIS` stream keeps 30 d (max 6 GiB, discard new). Service data (`aegis_proc`, `aegis_effects`, the
records bucket, `aegis_blobs`) keeps 7 d. Membership follows B-4. Link and ticket records have no expiry. B-12.3
(managed PostgreSQL/Redis/Kafka/S3) is settled by Q-2917: none is used.
Ids: IF-14, STR-7, STR-8, ING-5.

**B-12.4 Nodes and zones (Q-2919) — closed.**

> да

Decision: production runs 3 NATS nodes in one zone, disk ≥ 30 GiB per node, and R3 for the stream, every bucket and
the Object Store. `nats.replicas` defaults to 3; 1 is for development only.
Ids: STR-4, MIG-3.

**B-12.5 Backup RPO/RTO — moved to Out of scope (TODO).** NATS backup and restore belong to the NATS platform
component, ticket SRE-1258. aegis neither performs nor requires a backup. Rollout step 1 only records the platform's
backup state and does not wait for SRE-1258.
Ids: MIG-3.

**B-12.6 Storm backlog latency (Q-2925) — closed.**

> да, до 5 минут

Decision: during a storm, a processing backlog of up to 5 minutes is acceptable. No extra parallelism or quota work is
needed before go-live. The 5-minute objective is made visible by metrics, an alert and a dashboard (B-13).
Ids: EFR-19, OBS-9, OBS-12, OBS-14.

## B-13 — Observability (follow-up to Q-2925) — closed

> > шторм допустима задержка разбора очереди до 5 минут
>
> но тут сразу поднимается приоритет метрик как nats (уже не наша боль - можно унести из todo), так и aegis
> давай в код заложим возможность отправки спанов,  а в aegis - метрики исходя из 4GS

> да запускай

Decision: there is a new capability `observability`. Ingress, hosts and effectors can export OpenTelemetry spans. Each
hook path has one trace, carried in W3C `traceparent`/`tracestate` NATS headers on every bus message. aegis metrics
follow the four golden signals for every process kind, module and effector, with bounded label cardinality. The
5-minute storm objective has an alert and a dashboard. NATS server metrics are not ours (SRE-1258).
Ids: OBS-1 … OBS-15; IF-25, ING-13, OBX-9, MOD-23; RLM-11.

## B-14 — Follow-up after edition 2: create retry marker, several links per ticket (Q-2941 … Q-2946) — closed

**Q-2941 Marker of a create retry after `write_not_confirmed` — closed.** Question: «повторное создание тикета после
write_not_confirmed идёт с тем же маркером, как сделал исполнитель — так?»

> да

Decision: the retry after `write_not_confirmed` (the next alert repeat, `retry_create`, `/aegis recreate`) re-arms the
create with the same marker, so the effector first searches by the old marker. This revises the earlier record of
Q-2936, which said «с новым маркером». `recreate` is the same `retry_create` path in every case, so it always keeps the
marker.
Ids: YT-12, TKM-2, TKM-15; YTE-22; EFC-18.

**Q-2942 Relink with several open links — closed.** Question: «если к тикету привязано несколько открытых линков,
relink этого тикета на другой переносит их все — так?» (SRE-12 with links A and B; `/aegis relink SRE-40` on SRE-12
moves both to SRE-40 and closes SRE-12 as a duplicate.)

> да

Decision: relink moves every open link of the ticket.
Ids: CMD-17, LNM-14, LNM-17, EFR-28.

**Q-2943 / Q-2944 Closure of a ticket with several links — closed.** Question Q-2943: «когда закрывается тикет с
несколькими линками, закрытие считается успешным (closed), если закрылся хотя бы один из них — так?»

> мне бы хотелось атомарности транзакций
> те либо все, либо никто
> отказ (rollback) такой псевдо транзакции - вручную
> многократный отказ - повод упасть (не смертельно - ну будем мы какое-то время без тикетов только на алерта
> но надо придумать как потом реконсилировать)

Question Q-2944: «откат вручную значит, что модуль закрытия сам выполняет компенсирующие шаги (заново открывает уже
закрытые им линки), если хотя бы один линк закрыть не удалось, — не NATS-транзакция и не оператор — так?»

> да

Q-2944 revised (where the compensation lives):

> 2944 - не уверен, что модуль
> скорее модуль примитивов (те на пару уровней глубже)
> или даже графана - эффектор - но тогда у нее сильно больше логики и мне это не нравится

Decision: closure of a ticket with several links is all-or-nothing: it succeeds only when every link closed; when a link
fails, the links already closed in this operation are reopened by automatic compensating steps (not a NATS transaction,
not an operator). Repeated failure halts the owning module without stopping aegis: alerts keep being handled without
ticket closure meanwhile, and a reconciliation runs after the halt. The operation and its compensation live at the
primitives level, a couple of levels below the closure module: the effect runtime (`EFR-28`), not the `closure` module
and not an effector. The owner was not sure about the placement («не уверен»); the runtime is the level the owner
preferred. The owner asked for the reconciliation after a halt to be designed; this change gives a minimal design
(resume requests a `force` check; leftovers are `state_mismatch`).
Ids: EFR-28, EFR-29; LNM-8, LNM-9, LNM-17; CLM-2, CLM-3, CLM-4, CLM-9, CLM-11; RCN-4, RCN-9; IF-14; OBS-10, OBS-12.

**Q-2945 Relink all-or-nothing — closed.** Question: «relink нескольких линков тоже работает по принципу «либо все,
либо никто» с тем же компенсирующим откатом — так?»

> 2945 - да

Decision: relink of several links is all-or-nothing with the same compensation in the same runtime primitive; YouTrack
is written only after every link moved.
Ids: CMD-17, EFR-28, EFR-29, LNM-14, LNM-17.

**Q-2946 Repair of `ticket_unbound` — closed.** Question: «при check --force тикет ticket_unbound закрывается как
дубликат тикета первого из линков, которые на него ещё ссылаются, но уже привязаны к другому тикету — так?»

> да

Decision: `check --force` closes a `ticket_unbound` ticket as a duplicate of the ticket carried by the first link, in
the index order of `ticket.<T>`, among the listed links that still reference it but are already bound to another
ticket.
Ids: RCN-17, RCN-4; YT-5.

## B-15 — Round-9 executor choices (Q-2948 … Q-2957) — closed

The coordinator asked the owner to decide on the eight choices the round-9 executor had made while applying
Q-2941…Q-2946. Each question quotes the choice; the owner's words are verbatim.

**Q-2948 Choice 1, layer — closed.** Question: «модуль примитивов для групповой операции — это рантайм в хостах
модулей (уровень EFR, ниже доменных модулей), а не эффектор, так сделал исполнитель — так?»

> да

Decision: the runtime (EFR) is the primitives level below the domain modules; no effector is involved.
Ids: EFR-28; D-56.

**Q-2949 Choice 2, step order and skips — closed.** Question: «шаги групповой операции идут по одному, в порядке
индекса линков тикета, а откат — в обратном порядке; линк, который уже закрыт или устарел, пропускается и отказом не
считается — так?»

> да

Decision: steps run one at a time in index order and compensation runs in reverse order; a `closed` or `stale` answer
is skipped, not failed.
Ids: EFR-28; LNM-17.

**Q-2950 Choice 3, closed event held until commit — closed.** Question: «линк, закрытый внутри групповой операции, не
публикует событие закрытия до коммита всей группы; если группа откатилась, никто ниже по цепочке не узнаёт о закрытии,
которого не было — так?» (link signals commit/undo, LNM-17)

> да

Decision: TEV-6 is held until `commit`; a compensated close emits nothing downstream.
Ids: LNM-8, LNM-17; EFR-28.

**Q-2951 Choice 4, defaults — closed.** Question: step wait 10 min (`runtime.group.step_wait`, closure passes
`closure.close_wait`); one re-send per step then `no_answer`; halt after 3 consecutive failures
(`runtime.group.halt_after`, 1–20), a success resets — «так?»

> да

Decision: the defaults stand as chosen.
Ids: EFR-28, EFR-29; CLM-11.

**Q-2952 Choice 5, what halts — closed.** Question: halt applies to the whole process type (`closure` or `command`
with all verbs), flag in `aegis_catalog` key `halt.<type>`; alert intake, linking and ticket creation keep running —
«так?»

> да

Q-2952 addition (counters per process type):

> 2952 и счетики - тоже на тип процесса

Decision: the halt applies per process type, and the consecutive-failure counter is kept per process type too — every
kind of group operation the type owns counts in the same `halt.<type>` (the `close` and `relink` operations of
`command` both count in `halt.command`).
Ids: EFR-29; IF-14; OBS-10, OBS-12.

**Q-2953 Choice 6, resume and reconciliation — closed.** Question: operator resumes with
`aegis module resume <type>`, which starts a forced check of scope `all`; it reuses `state_mismatch`; a link stuck
mid-operation on an unresolved ticket stays unrepaired with reason `group_op_pending` in the report — «так?»

> да

Decision: the resume and reconciliation design stands as chosen.
Ids: EFR-29; RCN-4, RCN-9.

**Q-2954 / Q-2955 Choice 7, YouTrack write after relink — closed (overrides round-9 choice 7).** Owner: «сложный
вопрос / атомарность говорит, что мы хотим получить все или ничего или остановиться и ждать оператора выдав поломку /
что рекомендуешь ты?» Coordinator question: «запись в YouTrack при relink (закрыть старый тикет как дубликат) —
последний шаг групповой операции: её окончательный отказ откатывает перенос линков и увеличивает счётчик отказов —
так?»

> да

Decision: the YouTrack write is the last step of the relink group operation, performed by the runtime after every link
step and before `commit`; its final failure undoes the link moves and counts as a failure of the process type. This
replaces round-9 choice 7 (the write outside the group, whose failure did not undo the committed link change).
Ids: EFR-28; CMD-17, CMD-18; LNM-14, LNM-17.

**Q-2956 The YouTrack write of `/aegis close` — closed (new).** Question: «при /aegis close установка Done в YouTrack
тоже последний шаг групповой операции закрытия линков: её окончательный отказ заново открывает уже закрытые линки и
увеличивает счётчик отказов — так?»

> да

Decision: `/aegis close` closes every current link as one all-or-nothing group operation of the runtime whose last
step is the `set_state` `Done` write; its final failure reopens the closed links and counts as a failure of the
process type. The command verbs run their group operations themselves (the runtime drives them); `closure` keeps the
resolution sources `workflow`, `poll` and `reconcile`, and the command resolution ends `rejected:<reason>` (CLM-15,
CLM-16).
Ids: EFR-28; CMD-16, CMD-18; LNM-8, LNM-9; RV-15; CLM-15, CLM-16.

**Q-2957 Choice 8, recreate — closed.** Question: «/aegis recreate — это тот же путь retry_create, и правило «тот же
маркер» действует для любого его вызова — так?»

> пиши номер чтобы я понимал сколько вопросов я ответил и сколько осталось
>
> 2957 да

Decision: `/aegis recreate` is the `retry_create` path, and the same-marker rule holds for every use of it.
Ids: TKM-15; YT-12; YTE-22; EFC-18.

All eight round-9 choices are answered. Changes vs round 9: choice 7 overridden (Q-2955), new Q-2956 (the close
command), counters per process type (Q-2952 addition). Choices 1–6 and 8 stand as made (Q-2948…Q-2953, Q-2957).

**Q-2973 Partial YouTrack write in relink — closed.** Question: «При relink связь `duplicates` в YouTrack записалась,
а состояние `Duplicate` окончательно не записалось. aegis откатывает перенос линков, выдаёт поломку
`compensation_failed` и оставляет связь в YouTrack (она видна в `/aegis check`), а не удаляет её сам. Так?»

> Да

Decision: a write step that fails after at least one of its items was written ends `compensation_failed`, with the
written items in `not_undone`; the runtime does not undo YouTrack writes; reconciliation reports the partial write
(`partial_write`) and does not remove it.
Ids: EFR-28, EFR-29; RCN-4, RCN-9.

## B-16 — NATS as a platform component (decisions of SRE-1258) — closed

These are decisions the owner took in session SRE-1258 (2026-11-23); they change `MIG-3` steps 1–5 and `IF-14`. The
decisions as the SRE-1258 session sent them (verbatim):

> SRE-1258: решения владельца по NATS для aegis приняты — они меняют спеку aegis v2 (MIG-3 шаги 2–5, IF-14).
>
> Это не предложение на обсуждение, а принятые владельцем решения (сессия SRE-1258, 2026-11-23). Реализация идёт в SRE-1258; на кластере пока ничего не развёрнуто — `aegis-nats` (helm-unified, nats 2.11.4, 1 узел) работает как раньше.
>
> Что решено:
> 1. NATS уходит из helm aegis. Платформа владеет кластером: компонент `sre/k8s platform/13.nats`, upstream чарт `nats` 2.15.3 (не helm-unified, не оператор). Один экземпляр на потребителя; для aegis — namespace `nats-aegis`, адрес `nats://nats.nats-aegis.svc:4222` (релиз `nats`). 3 узла, R3, PVC 30Gi (`dell-sre-ld5`), `max_file_store` 20Gi.
> 2. Конфигурацией streams и бакетов aegis (AEGIS, KV_aegis, KV_aegis_records и будущие: replicas, MaxAge, max_bytes, discard, TTL) владеют values платформенного компонента; `aegis provision` лимиты не выставляет. Слова владельца: «в aegis нужно править k8s значения при необходимости - а вот храним мы их в платформе». aegis core может по-прежнему сам создавать отсутствующие stores, но его проверки при старте (storage, subjects, TTL) должны совпадать с values.
> 3. Переезд данных (вместо MIG-3 шагов 2–4 «перевести класс хранения и отмасштабировать StatefulSet aegis-nats»): остановить core → `nats stream backup --consumers` AEGIS, KV_aegis, KV_aegis_records из aegis-nats → restore в аккаунт AEGIS платформенного NATS → сверка счётчиков → R3 через values → `nats.url` core = `nats://nats.nats-aegis.svc:4222` → запуск core → удаление релиза `aegis-nats` и его PVC. Пароли пользователей `core`, `probe`, `sys` переносятся как есть.
> 4. Бэкап и восстановление — платформа (SRE-1258): CronJob в чарте, раз в сутки `0 2 * * *` (02:00 UTC), все streams аккаунта включая KV_* и OBJ_*, `--consumers`, SHA256SUMS + manifest, в `s3://ak8seu51-nats-backups/ak8seu51/nats-aegis/<UTC>/`, хранение 30 дней lifecycle бакета; отдельный пользователь `backup` в аккаунте AEGIS. Процедура восстановления — KB-статья.
> 5. `max_payload` в платформенном NATS — пока 1 MiB; повышение (ING-7) — изменение values платформы.
>
> Что затронуто в спеке aegis v2: MIG-3 шаг 2 (класс хранения aegis-nats) и шаг 3 (масштабирование StatefulSet) заменяются переездом на платформенный NATS; MIG-3 шаг 4 (R3) и шаг 5 / IF-14 (лимиты streams через `aegis provision`) — делаются values платформы; MIG-3 шаг 1 (состояние бэкапа) — читать из SRE-1258.

The owner's go to apply them to this change (to the coordinator's question «отдаю эксперту v2 внести эти решения в
add-aegis-v2 (MIG-3, IF-14 и всё, что на них ссылается, плюс README), а затем сделаю локальный коммит в aegis.new?»):

> Да

Decision: the NATS cluster is the platform instance `nats-aegis`; the values of the platform component own every
stream and bucket setting, `aegis provision` sets none; the v1 data moves by backup and restore; backup and restore
are the platform's; `max_payload` starts at 1 MiB and is raised only in the platform values. `MIG-3` step 3 follows the
order of decision 3 (stop, backup, restore, count check, R3 through the values, `nats.url`, start, removal); the
streams are declared in the platform values only after their restore, because a restore needs the stream to be absent
(SRE-1258 design S-57). Step 4 declares the v2 buckets and, after probe P-30, per-message TTL on the data bucket.
Ids: MIG-3, IF-14, IF-7, STR-4, STR-8, ING-7, ING-9, IF-15; probes P-3, P-15, P-30; design D-48, D-57.

## Out of scope (TODO)

These items are decided as **not part of add-aegis-v2**. No requirement in this change depends on them.

- **Telegram, entirely.** The telegram-effector capability is deleted from this change. Telegram routes and the
  `tg_notify` family are removed. CMD-13 states the exclusion. The TODO covers:
  - fine-grained Telegram command rights and their configuration (Q-2898: «для tg нужна будет тонкие права и их
    настрока - так что это в todo»);
  - ticket binding of a Telegram command (B-1.4);
  - exposure (webhook or polling) and delivery guarantees (B-7);
  - reading the chat as an application (a user client, not the Bot API) after an effector crash, so the
    effector-owned delivery guarantee also covers Telegram (replies to S-2903/S-2904).
- **PostgreSQL** as an additional read layer beside KV, for reports and history. It is not a replacement for KV
  (Q-2917: «только в todo как еще один слой помимо kv»).
- **NATS backup/restore and NATS as a platform component** (`sre/k8s platform/13.nats`, instance `nats-aegis`),
  including NATS server metrics and the configuration of every aegis stream and bucket: ticket **SRE-1258** (decided,
  B-16). aegis requires no backup of its own (MIG-3 step 1 only records the platform state; OBS-15).
