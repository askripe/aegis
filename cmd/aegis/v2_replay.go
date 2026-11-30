package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/migrate"
)

// The MIG-8 rollback replay commands. Each runs one-shot with the host
// configuration: it opens the administrative connection, computes consumer ack
// floors, and writes its summary as one JSON value on stdout.

// v1HookPoster posts one hook body to the v1 HTTP route of its source under
// the base URL of --v1-url.
type v1HookPoster struct {
	base   *url.URL
	client *http.Client
}

func newV1HookPoster(raw string) (*v1HookPoster, error) {
	base, err := url.Parse(raw)
	if err != nil || base.Scheme != "http" && base.Scheme != "https" || base.Host == "" {
		return nil, errors.New("command line: --v1-url must be an http or https base URL")
	}
	return &v1HookPoster{base: base, client: &http.Client{Timeout: 30 * time.Second}}, nil
}

func (p *v1HookPoster) PostHook(ctx context.Context, source, hookType string, body []byte) error {
	path, err := migrate.V1HookRoute(source, hookType)
	if err != nil {
		return err
	}
	target := *p.base
	target.Path = strings.TrimSuffix(target.Path, "/") + path
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := p.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("v1 route %s answered %s", path, strconv.Itoa(response.StatusCode))
	}
	return nil
}

// v2HookReplaySources pairs every hook subject the v2 host consumes with the
// consumer that bounds its replay: the stage consumer of the ingress hook and
// every process consumer that takes an aegis.in.* subject directly.
func v2HookReplaySources(loaded *effectrt.LoadResult, mapper host.SubjectMapper) ([]migrate.HookReplaySource, error) {
	if loaded == nil {
		return nil, errors.New("replay: definitions are required")
	}
	sources := []migrate.HookReplaySource{{
		Subject: "aegis.in.alertmanager.notification", Consumer: mapper.IngestConsumer(),
	}}
	seen := map[string]bool{"aegis.in.alertmanager.notification": true}
	for name, definition := range loaded.Definitions {
		for _, trigger := range append(append([]effectrt.Trigger{}, definition.Start...), definition.Signals...) {
			if !strings.HasPrefix(trigger.Subject, "aegis.in.") {
				continue
			}
			subject, err := mapper.Subject(trigger.Subject)
			if err != nil {
				return nil, fmt.Errorf("replay: hook subject %s: %w", trigger.Subject, err)
			}
			if seen[subject] {
				continue
			}
			seen[subject] = true
			sources = append(sources, migrate.HookReplaySource{Subject: subject, Consumer: mapper.ProcessConsumer(name)})
		}
	}
	return sources, nil
}

// replayConsumerReader is the consumer-info half the replay commands need; it
// is satisfied by the same JetStream manager the other one-shot commands use.
func replayConsumerReader(ctx context.Context, conn any) (migrate.ConsumerReader, error) {
	manager, err := v2ConsumerManagerFactory(ctx, conn)
	if err != nil {
		return nil, err
	}
	reader, ok := manager.(migrate.ConsumerReader)
	if !ok {
		return nil, errors.New("replay: the consumer manager cannot read consumer info")
	}
	return reader, nil
}

func runV2ReplayHooks(ctx context.Context, cfg config.V2Config, v1URL string, output io.Writer, logger *slog.Logger) error {
	poster, err := newV1HookPoster(v1URL)
	if err != nil {
		return err
	}
	loaded, err := loadV2Definitions(cfg)
	if err != nil {
		return err
	}
	mapper, err := host.NewSubjectMapper(cfg.Host.Mode)
	if err != nil {
		return err
	}
	sources, err := v2HookReplaySources(loaded, mapper)
	if err != nil {
		return err
	}
	conn, err := openV2Host(ctx, cfg, true, logger)
	if err != nil {
		return err
	}
	defer conn.Close()
	reader, err := replayConsumerReader(ctx, conn)
	if err != nil {
		return err
	}
	result, err := migrate.ReplayHooks(ctx, migrate.ReplayHooksOptions{
		Stream: cfg.NATS.Stream, Sources: sources, Consumers: reader,
		Messages: migrate.StreamReader{JS: conn.JetStream(), Stream: cfg.NATS.Stream}, Poster: poster,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}

func runV2ReplayLinks(ctx context.Context, cfg config.V2Config, output io.Writer, logger *slog.Logger) error {
	conn, err := openV2Host(ctx, cfg, true, logger)
	if err != nil {
		return err
	}
	defer conn.Close()
	result, err := migrate.ReplayLinks(ctx, migrate.ReplayLinksOptions{
		Data: conn.Data(), Publisher: conn.BusV2(),
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}

func runV2ReplayClosure(ctx context.Context, cfg config.V2Config, output io.Writer, logger *slog.Logger) error {
	conn, err := openV2Host(ctx, cfg, true, logger)
	if err != nil {
		return err
	}
	defer conn.Close()
	reader, err := replayConsumerReader(ctx, conn)
	if err != nil {
		return err
	}
	result, err := migrate.ReplayClosure(ctx, migrate.ReplayClosureOptions{
		Stream: cfg.NATS.Stream, Consumers: reader,
		Messages:  migrate.StreamReader{JS: conn.JetStream(), Stream: cfg.NATS.Stream},
		Publisher: conn.BusV2(),
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}

// runV2Takeover is aegis migrate takeover (MIG-6 as amended by P-44): host
// configuration, one-off, run with v1 stopped and before any host in
// production mode starts.
func runV2Takeover(ctx context.Context, cfg config.V2Config, output io.Writer, logger *slog.Logger) error {
	loaded, err := loadV2Definitions(cfg)
	if err != nil {
		return err
	}
	conn, err := openV2Host(ctx, cfg, true, logger)
	if err != nil {
		return err
	}
	defer conn.Close()
	manager, err := v2ConsumerManagerFactory(ctx, conn)
	if err != nil {
		return err
	}
	maxInFlight := map[string]int{}
	for _, pair := range migrate.TakeoverPairs {
		maxInFlight[pair.Type] = cfg.Host.Type(pair.Type).MaxInFlight
	}
	result, err := migrate.Takeover(ctx, migrate.TakeoverOptions{
		Stream: cfg.NATS.Stream, Consumers: manager, Definitions: loaded.Definitions, MaxInFlight: maxInFlight,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}
