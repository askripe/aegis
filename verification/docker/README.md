# Docker verification harness

This Compose project runs the historical v1 workflow with isolated local dependencies. For v2 verification, use the [root test commands](../../README.md#verify-locally).

The environment contains a v1 image built from the historical checkout, one file-backed NATS JetStream server, a controlled YouTrack double, and an optional nats-box service. Docker Compose gives the project its own network and named NATS volume.

## Inputs

Copy `secrets.env.example` to the ignored `secrets.env`, replace both placeholders with disposable local values, and restrict the file to its owner. The same `YOUTRACK_TOKEN` value is used by aegis and the double; the double never records request headers.

Tag a locally built v1 image as `aegis-example:v1`. Set the dependency images to fixed references available to Docker:

```sh
export NATS_IMAGE='replace-with-your-nats-reference'
export NATSBOX_IMAGE='replace-with-your-nats-box-reference'
export PYTHON_IMAGE='replace-with-your-python-reference'
```

Go and Python run only inside containers. The Python image uses only its standard library and the script is mounted read-only.

## Lifecycle

Run each block from the repository root.

Validate the resolved Compose model before creating resources:

```sh
cd verification/docker
docker compose --env-file secrets.env config --quiet
```

Start the isolated dependencies and candidate:

```sh
cd verification/docker
docker compose --env-file secrets.env up --detach
docker compose --env-file secrets.env ps
```

The candidate is available only on `127.0.0.1:18080`; the double control API is available only on `127.0.0.1:18081`. Inspect candidate startup without printing container environments:

```sh
cd verification/docker
docker compose --env-file secrets.env logs --no-color aegis
```

Inspect the redacted YouTrack state:

```sh
curl --silent --show-error http://127.0.0.1:18081/__control/state | jq .
```

Stop containers while preserving the NATS volume for restart verification:

```sh
cd verification/docker
docker compose --env-file secrets.env stop
```

Destroy all local verification state after evidence capture:

```sh
cd verification/docker
docker compose --env-file secrets.env down --volumes --remove-orphans
```

## YouTrack control API

The double implements the four API calls used by aegis and exposes control paths that do not require the test token:

| Method and path | Purpose |
|---|---|
| `GET /__control/health` | readiness |
| `GET /__control/state` | requests, issues, comments, resolution state, and pending faults |
| `POST /__control/reset` | clear all in-memory YouTrack state |
| `POST /__control/issues/<id>/resolve` | resolve an issue at a valid fixed epoch or the supplied `resolved` value |
| `POST /__control/faults` | queue a method/path-specific delay, status, headers, and JSON body |

A fault body has this form:

```json
{
  "method": "GET",
  "path": "/api/issues/OPS-1?fields=resolved",
  "remaining": 1,
  "status": 503,
  "delay_ms": 0,
  "headers": {},
  "body": {"error": "controlled failure"}
}
```

Use a delay greater than 10000 milliseconds to exercise the bounded YouTrack timeout. Use a 3xx status and a `Location` header to prove redirects are not followed. Reset is destructive only to the disposable in-memory double; NATS verification state is independent.
