package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/migrate"
	"github.com/askripe/aegis/internal/modules/aggregate"
	"github.com/askripe/aegis/internal/modules/command"
	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

// consumerManagerProvider is the only missing low-level integration seam. It is
// satisfied by natsx once its existing JetStream manager is exposed. Tests inject
// the same manager used by effectrt and migrate; no second NATS stack is built.
type consumerManagerProvider interface {
	ConsumerManager() effectrt.ConsumerManager
}

type jetStreamProvider interface {
	JetStream() jetstream.JetStream
}

var v2ConsumerManagerFactory = func(_ context.Context, conn any) (effectrt.ConsumerManager, error) {
	if provider, ok := conn.(consumerManagerProvider); ok {
		return provider.ConsumerManager(), nil
	}
	if provider, ok := conn.(jetStreamProvider); ok {
		return provider.JetStream(), nil
	}
	return nil, errors.New("integration: natsx.Conn does not expose its existing JetStream consumer manager")
}

func init() {
	v2ProvisionRunner = runV2Provision
	v2InventoryRunner = runV2Inventory
	v2RoleRunner = runV2Roles
}

func runV2Provision(ctx context.Context, cfg config.V2Config, logger *slog.Logger) error {
	if _, err := loadOrderedProcedures(cfg, logger); err != nil {
		return err
	}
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
	maxInFlight := make(map[string]int, len(loaded.Definitions))
	for name := range loaded.Definitions {
		maxInFlight[name] = cfg.Host.Type(name).MaxInFlight
	}
	result, err := migrate.Provision(ctx, manager, migrate.ProvisionOptions{
		Stream: cfg.NATS.Stream, Definitions: loaded.Definitions, MaxInFlight: maxInFlight,
		CheckStores: func(context.Context) error { return nil }, Logger: logger,
	})
	if err != nil {
		return err
	}
	logger.Info("provision complete", "created", result.Created, "existing", result.Existing, "skipped", result.Skipped)
	return nil
}

func runV2SeedShadow(ctx context.Context, cfg config.V2Config, output io.Writer, logger *slog.Logger) error {
	if cfg.Host == nil || cfg.Host.Mode != "shadow" {
		return errors.New("seed-shadow requires host.mode shadow")
	}
	productionCfg := cfg
	productionHost := *cfg.Host
	productionHost.Mode = "normal"
	productionCfg.Host = &productionHost
	production, err := openV2Host(ctx, productionCfg, true, logger)
	if err != nil {
		return err
	}
	defer production.Close()
	shadow, err := openV2Host(ctx, cfg, false, logger)
	if err != nil {
		return err
	}
	defer shadow.Close()
	// migrate.SeedShadow is the single seed implementation (MIG-4): create-only
	// copies, an identical rerun is a no-op, an interrupted seed resumes with
	// the missing keys, and divergent shadow work is reported, never replaced.
	copied, err := migrate.SeedShadow(ctx, production.Data(), shadow.Data())
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(map[string]any{"copied": copied})
}

func runV2Inventory(ctx context.Context, cfg config.V2Config, output io.Writer, logger *slog.Logger) error {
	conn, err := openV2Host(ctx, cfg, true, logger)
	if err != nil {
		return err
	}
	defer conn.Close()
	manager, err := v2ConsumerManagerFactory(ctx, conn)
	if err != nil {
		return err
	}
	proc, err := conn.Store(store.KindProc)
	if err != nil {
		return err
	}
	return migrate.WriteInventory(ctx, output, migrate.InventoryOptions{
		Data: conn.Data(), Proc: proc, Consumers: manager, Stream: cfg.NATS.Stream,
		V1Consumers: []string{"linking", "ticket", "closure"},
	})
}

func loadV2Definitions(cfg config.V2Config) (*effectrt.LoadResult, error) {
	// Administrative loads have no live registry. Use an explicit schema-known
	// operation set rather than treating every possible sink as registered.
	return loadV2DefinitionsWithOperations(cfg, func(target, op string) bool {
		return (target == "youtrack" && op == "comment") || (target == "grafana" && op == "render_panel")
	})
}

func loadV2DefinitionsWithOperations(cfg config.V2Config, registered aggregate.OperationRegistered) (*effectrt.LoadResult, error) {
	if cfg.Host == nil {
		return nil, fmt.Errorf("host configuration is required")
	}
	// The domain links (enrich settings validator and registration builder)
	// are registered for every definition load of the binary, including the
	// migration and replay roles, not only the host role (F-174).
	registerEnrichDomainLinks(cfg)
	command.SetAllowedLists(cfg.Host.AllowedStates, cfg.Host.AllowedLinkTypes)
	loaded, err := effectrt.LoadDefinitions(cfg.Host.ProceduresDir, effectrt.LoadOptions{
		DomainSettingsValidators: map[string]effectrt.DomainSettingsValidator{
			"aggregate": func(settings any) error {
				return aggregate.ValidateLoadedSettings(settings, registered)
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return loaded, nil
}
