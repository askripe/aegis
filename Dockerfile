# Multi-stage image for the role-capable v2 cmd/aegis binary. The build context
# is the module root. Runtime configuration is mounted at
# /etc/aegis/aegis.yaml, and Deployments select roles with --roles. Procedure
# and process definitions are loaded from the read-only /etc/aegis/procedures
# tree at startup.
# See openspec/changes/add-aegis-v2/specs/process-lifecycle/spec.md, IF-18.

FROM golang:1.26.10-alpine AS build
ENV GOTOOLCHAIN=local
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /aegis ./cmd/aegis

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata \
 && adduser -D -u 10001 aegis
COPY --from=build /aegis /usr/local/bin/aegis
COPY procedures/ /etc/aegis/procedures/
USER 10001
ENV TZ=UTC
EXPOSE 8080 8081
ENTRYPOINT ["aegis"]
