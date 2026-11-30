# Configuring aegis v1

## 1. Configuration sources

aegis reads configuration exactly once during process startup from two sources:

| Source | Contents | Selection |
|---|---|---|
| YAML file | eight non-secret application values | `-config <path>`; default `/etc/aegis/aegis.yaml` |
| process environment | `NATS_PASSWORD`, `YOUTRACK_TOKEN` | fixed variable names |

There is no command-line override for an individual key, offline validation mode, file watcher, or secret reload. Any configuration or secret change requires a process restart.

The normative contract is [IF-18](../../../openspec/specs/process-lifecycle/spec.md) and the YouTrack-specific contract is [YT-18](../../../openspec/specs/ticketing/spec.md).

## 2. Complete YAML schema

```yaml
nats:
  url: nats://nats:4222
  user: core
  stream: AEGIS
  kv_bucket: aegis
  records_bucket: aegis_records
http:
  listen: 0.0.0.0:8080
youtrack:
  base_url: https://youtrack.example
procedures:
  dir: /etc/aegis/procedures
```

| Key | Required form | Runtime meaning |
|---|---|---|
| `nats.url` | scalar URL with scheme `nats` or `tls` and a host | NATS connection address; credentials belong in separate fields |
| `nats.user` | non-empty scalar | NATS username used with `NATS_PASSWORD` |
| `nats.stream` | non-empty scalar | JetStream stream used for `aegis.>` events |
| `nats.kv_bucket` | non-empty scalar | persistent data bucket for links, memberships, and ticket indexes |
| `nats.records_bucket` | non-empty scalar | seven-day source-record bucket |
| `http.listen` | scalar `host:port`, decimal port `0`…`65535` | shared HTTP listener address |
| `youtrack.base_url` | scalar URL with scheme `http` or `https` and a host | prefix to which `/api/...` paths are appended literally |
| `procedures.dir` | non-empty scalar | directory containing procedure YAML and optional `modules/` child |

Use a fixed non-zero HTTP port in a deployment even though port `0` is valid for local ephemeral binding. Use a YouTrack origin without a trailing slash or path component; the client does not normalize the configured base before appending its API paths.

Do not place credentials in `nats.url`. The NATS client receives the configured user and `NATS_PASSWORD` separately, and operational logs may include the connection URL with URL user information removed.

## 3. Secret variables

| Variable | Consumer | Required capability | Validation time |
|---|---|---|---|
| `NATS_PASSWORD` | NATS client with `nats.user` | connect; inspect/create required JetStream resources and durable consumers; publish, consume, and acknowledge `aegis.>` | connection is attempted during startup |
| `YOUTRACK_TOKEN` | YouTrack client | resolve the project used by `ticket.yaml`; create issues; add comments; read `resolved` | only presence is checked at startup; authorization is exercised on the first relevant ticket operation |

Unset, empty, or space-only values stop startup and name the variable without printing its value. A malformed YAML file or another invalid key likewise does not include either secret in the error.

The YouTrack token is sent as `Authorization: Bearer <token>`. It is not included in logs or errors. YouTrack reachability and token correctness are deliberately not checked at startup, so a process can become ready and later fail ticket handling if this dependency is wrong.

## 4. Validation behaviour

Configuration loading follows this order:

1. read the selected file;
2. parse one YAML document whose root is a mapping;
3. read the eight known scalar keys;
4. reject duplicate keys or sections and malformed YAML;
5. collect all missing or empty required keys and variables;
6. validate the two URLs and listener form;
7. load and compile procedures;
8. connect to NATS and check resources;
9. create consumers and bind HTTP.

Unknown keys are ignored when unique. YAML aliases and merge keys are accepted according to `yaml.v3`; an explicit key overrides a merged value. A known section must be a mapping, and every known value must be a scalar. Only the first YAML document is configuration input; malformed or duplicate content is rejected without echoing its values.

The loader names configuration problems but deliberately hides the rejected value. Typical final process output is one JSON `start failed` record with an error naming the file, key, or environment variable.

## 5. Procedure-directory requirements

`procedures.dir` is validated for non-emptiness by the configuration loader. The procedure loader then requires the directory to exist and reads sorted `*.yaml` files directly within it. It also reads sorted module files from `procedures.dir/modules/` when that child exists.

For v1, install exactly:

```text
closure.yaml
linking.yaml
ticket.yaml
youtrack.yaml
modules/links.yaml
modules/records.yaml
```

Any schema, reference, name, trigger, scope, or CEL compilation error stops startup before NATS is contacted. Non-YAML files are ignored. `procedures/later/` and templates are not part of the active directory.

## 6. Local secret file

For a local shell or Docker run, keep secrets in an untracked file outside any committed configuration:

```text
NATS_PASSWORD=replace-with-local-value
YOUTRACK_TOKEN=replace-with-local-value
```

```sh
chmod 600 ./aegis.secrets.env
set -a
. ./aegis.secrets.env
set +a
```

Do not print, commit, paste into command arguments, or include this file in an image build context. Prefer a temporary working directory outside the repository when the local workflow cannot guarantee ignore rules.

## 7. Docker secret injection

Pass the local secret file through Docker without copying it into the image:

```sh
docker run --rm \
  --env-file ./aegis.secrets.env \
  --mount type=bind,src="$(pwd)/aegis.yaml",dst=/etc/aegis/aegis.yaml,readonly \
  --mount type=bind,src="$(pwd)/procedures/now",dst=/etc/aegis/procedures,readonly \
  aegis:local
```

The secret values become process environment variables. Docker metadata exposes the variable names, while access to their values remains subject to local Docker privileges.

## 8. Kubernetes secret injection

Store the two values in a Kubernetes Secret and map only the required keys:

```yaml
env:
  - name: NATS_PASSWORD
    valueFrom:
      secretKeyRef:
        name: aegis-runtime
        key: NATS_PASSWORD
  - name: YOUTRACK_TOKEN
    valueFrom:
      secretKeyRef:
        name: aegis-runtime
        key: YOUTRACK_TOKEN
```

Keep `aegis.yaml` and the procedure tree in non-secret read-only volumes. A rendered-manifest review should inspect Secret names and key names, not decoded values. Use the deployment platform's secret delivery mechanism rather than committing a Secret manifest containing plaintext or reusable encoded credentials.

## 9. Rotation and failure handling

Secret or configuration rotation requires replacement or restart of the process because values are captured at startup. For a controlled replacement:

1. update the external secret or configuration source;
2. render and review key names, mounts, and checksums without exposing values;
3. start the replacement with the unchanged NATS stream and bucket names;
4. wait for its `listening` record and readiness probe;
5. remove traffic from the old instance and allow its graceful drain.

A wrong NATS password prevents readiness. A wrong YouTrack token does not prevent readiness and instead causes redelivery when ticket work first reaches YouTrack. Changing a stream or bucket name selects a different logical state set and is a data migration, not ordinary credential rotation.

## 10. Safe troubleshooting boundary

Safe diagnostics may report:

- whether each required YAML key and environment variable exists;
- Secret and ConfigMap names and key names;
- file paths, ownership, and permissions;
- NATS resource names and non-secret configuration;
- HTTP statuses and YouTrack API paths;
- structured application log messages with sensitive fields omitted.

Diagnostics must not print environment values, Kubernetes Secret data, Authorization headers, webhook bodies, YouTrack request/response bodies, or complete rendered manifests that contain secrets.
