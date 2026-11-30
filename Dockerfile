# Multi-stage image for the current cmd/aegis binary. The build context is the
# module root. Runtime configuration is mounted at /etc/aegis/aegis.yaml; the
# listener address comes from its http.listen setting.
# See openspec/specs/process-lifecycle/spec.md, IF-18.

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
USER 10001
ENV TZ=UTC
EXPOSE 8080
ENTRYPOINT ["aegis"]
