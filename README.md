# Aegis

Aegis consumes Alertmanager webhooks through NATS JetStream. It groups alerts into episodes, creates and updates YouTrack issues, and can enrich tickets with Grafana context. Ingress, hosts and effectors run as separate roles.

- [Clean installation](docs/v2/clean-install.md)
- [Operations runbook](docs/v2/runbook.md)
- [OpenSpec](openspec/project.md)
- [Verification and documentation index](docs/README.md)

## Verify locally

From the repository root, run the Go tests in Docker. The clean-install tests start JetStream and HTTP test doubles inside the test process.

```sh
docker run --rm --mount type=bind,source="$PWD",target=/src,readonly \
  -w /src golang:1.26.10-alpine go test -count=1 ./...
docker run --rm --mount type=bind,source="$PWD",target=/src,readonly \
  -w /src/tools/celcheck golang:1.26.10-alpine go test -count=1 ./...
```

Render the Kubernetes templates locally with `kubectl kustomize deploy` and `kubectl kustomize deploy/shadow`. For an installation, configure the addresses, credentials and resources described in the clean-install guide.

Aegis is licensed under the [Apache License 2.0](LICENSE).
