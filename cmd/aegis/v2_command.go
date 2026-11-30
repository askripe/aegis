package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/modules/command"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
)

type v2Command int

const (
	v2RunRoles v2Command = iota
	v2Provision
	v2ModuleResume
	v2MigrateInventory
	v2MigrateSeedShadow
	v2MigrateReplayHooks
	v2MigrateReplayLinks
	v2MigrateReplayClosure
	v2MigrateTakeover
	v2VariablesCheck
)

// These seams keep argument/exit-status tests independent of NATS. Production
// implementations are wired below and in the role composition files.
var (
	v2RoleRunner = func(context.Context, config.V2Config, []config.Role, *slog.Logger) error {
		return errors.New("v2 role composition is not available")
	}
	v2ProvisionRunner = func(context.Context, config.V2Config, *slog.Logger) error {
		return errors.New("provision composition is not available")
	}
	v2InventoryRunner = func(context.Context, config.V2Config, io.Writer, *slog.Logger) error {
		return errors.New("inventory composition is not available")
	}
)

func runV2CLI(roleText string, positional []string, path string, getenv func(string) string, stdout io.Writer, logger *slog.Logger) int {
	command, roles, argument, err := parseV2Invocation(roleText, positional)
	if err != nil {
		logger.Error("start failed", "error", err.Error())
		return 1
	}
	cfg, err := config.LoadV2(path, roles, getenv)
	if err != nil {
		logger.Error("start failed", "error", err.Error())
		return 1
	}
	if command == v2RunRoles {
		return runV2RolesWithSignals(cfg, roles, logger)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	switch command {
	case v2Provision:
		err = v2ProvisionRunner(ctx, cfg, logger)
	case v2ModuleResume:
		err = runModuleResume(ctx, cfg, argument, stdout, logger)
	case v2MigrateInventory:
		err = v2InventoryRunner(ctx, cfg, stdout, logger)
	case v2MigrateSeedShadow:
		err = runV2SeedShadow(ctx, cfg, stdout, logger)
	case v2MigrateReplayHooks:
		err = runV2ReplayHooks(ctx, cfg, argument, stdout, logger)
	case v2MigrateReplayLinks:
		err = runV2ReplayLinks(ctx, cfg, stdout, logger)
	case v2VariablesCheck:
		err = runV2VariablesCheck(ctx, cfg, argument, stdout)
	case v2MigrateTakeover:
		err = runV2Takeover(ctx, cfg, stdout, logger)
	case v2MigrateReplayClosure:
		err = runV2ReplayClosure(ctx, cfg, stdout, logger)
	}
	if err != nil {
		logger.Error("start failed", "error", err.Error())
		return 1
	}
	return 0
}

func parseV2Invocation(roleText string, positional []string) (v2Command, []config.Role, string, error) {
	if roleText != "" {
		roles, err := config.ParseRoles(roleText)
		if err != nil {
			return 0, nil, "", err
		}
		if len(positional) != 0 {
			return 0, nil, "", errors.New("command line: unexpected argument")
		}
		return v2RunRoles, roles, "", nil
	}
	if len(positional) == 1 && positional[0] == "provision" {
		return v2Provision, []config.Role{config.RoleHost}, "", nil
	}
	if len(positional) == 3 && positional[0] == "module" && positional[1] == "resume" {
		return v2ModuleResume, []config.Role{config.RoleHost}, positional[2], nil
	}
	if len(positional) == 2 && positional[0] == "migrate" && positional[1] == "inventory" {
		return v2MigrateInventory, []config.Role{config.RoleHost}, "", nil
	}
	if len(positional) == 2 && positional[0] == "migrate" && positional[1] == "seed-shadow" {
		return v2MigrateSeedShadow, []config.Role{config.RoleHost}, "", nil
	}
	if len(positional) >= 2 && positional[0] == "migrate" && positional[1] == "replay-hooks" {
		v1URL, err := parseReplayHooksFlags(positional[2:])
		if err != nil {
			return 0, nil, "", err
		}
		return v2MigrateReplayHooks, []config.Role{config.RoleHost}, v1URL, nil
	}
	if len(positional) == 2 && positional[0] == "migrate" && positional[1] == "replay-links" {
		return v2MigrateReplayLinks, []config.Role{config.RoleHost}, "", nil
	}
	if len(positional) == 3 && positional[0] == "variables" && positional[1] == "check" {
		return v2VariablesCheck, []config.Role{config.EffectorRole("grafana")}, positional[2], nil
	}
	if len(positional) == 2 && positional[0] == "migrate" && positional[1] == "takeover" {
		return v2MigrateTakeover, []config.Role{config.RoleHost}, "", nil
	}
	if len(positional) == 2 && positional[0] == "migrate" && positional[1] == "replay-closure" {
		return v2MigrateReplayClosure, []config.Role{config.RoleHost}, "", nil
	}
	return 0, nil, "", errors.New("command line: unexpected argument")
}

// parseReplayHooksFlags reads the command-local flags of migrate replay-hooks:
// exactly one --v1-url pair naming the base URL of the v1 HTTP routes. Global
// flags (--config, --roles) stay before the subcommand, as in main.
func parseReplayHooksFlags(args []string) (string, error) {
	v1URL := ""
	for i := 0; i < len(args); i++ {
		if args[i] != "--v1-url" || i+1 >= len(args) || args[i+1] == "" || v1URL != "" {
			return "", errors.New("command line: replay-hooks expects one --v1-url <base url> after the subcommand")
		}
		v1URL = args[i+1]
		i++
	}
	if v1URL == "" {
		return "", errors.New("command line: replay-hooks requires --v1-url <base url>")
	}
	return v1URL, nil
}

func runV2RolesWithSignals(cfg config.V2Config, roles []config.Role, logger *slog.Logger) int {
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigs)
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	stopped := make(chan string, 1)
	go func() {
		s, ok := <-sigs
		if !ok {
			return
		}
		name := signalName(s)
		stopped <- name
		cancel(core.Stop{Signal: name})
	}()
	err := v2RoleRunner(ctx, cfg, roles, logger)
	var runErr *host.RunError
	switch {
	case err == nil:
		logger.Info("stopped")
		return 0
	case errors.Is(err, host.ErrStoppedBeforeStart):
		logger.Info("stopped before start completed", "signal", <-stopped)
		return 0
	case errors.As(err, &runErr):
		logger.Error("stopped on error", "error", err.Error())
		return 1
	default:
		logger.Error("start failed", "error", err.Error())
		return 1
	}
}

func openV2Host(ctx context.Context, cfg config.V2Config, checkOnly bool, logger *slog.Logger) (*natsx.Conn, error) {
	return openV2HostMetered(ctx, cfg, checkOnly, nil, logger)
}

// openV2HostMetered opens the host connection with the bus emitter of the host
// role; administrative and read-only connections pass nil.
func openV2HostMetered(ctx context.Context, cfg config.V2Config, checkOnly bool, busMetrics natsx.BusMetrics, logger *slog.Logger) (*natsx.Conn, error) {
	if cfg.Host == nil {
		return nil, errors.New("host configuration is required")
	}
	buckets := host.BucketOverrides(cfg.Host)
	// The shadow Object Store name travels only as BlobBucket: natsx.Config
	// Buckets are physical KV names, and the shadow Object Store is not a KV
	// store (MIG-4).
	blobBucket := buckets[store.KindBlobs]
	delete(buckets, store.KindBlobs)
	stageConsumer := natsx.DefaultStageConsumer
	stageSubject := "aegis.in.alertmanager.notification"
	if cfg.Host.Mode == host.ShadowMode {
		stageConsumer = "shadow-stage-ingest"
		stageSubject = "aegis.shadow.in.alertmanager.notification"
	}
	return natsx.OpenRole(ctx, natsx.Config{
		URL: cfg.NATS.URL, User: cfg.NATS.User, Password: cfg.NATS.Password, Stream: cfg.NATS.Stream,
		KVBucket: cfg.Host.KVBucket, RecordsBucket: cfg.Host.RecordsBucket,
		Replicas: cfg.NATS.Replicas, DuplicateWindow: cfg.NATS.DuplicateWindow, MemberTTL: cfg.NATS.MemberTTL,
		MaxBytes: hostMaxBytes(cfg.Host.MaxBytes), Buckets: buckets,
		BlobBucket: blobBucket, CheckOnly: checkOnly,
		// Administrative check-only opens (provision, inventory, resume, the
		// shadow production read) check the stores without requiring the stage
		// consumer, so provision itself creates it (IF-15, MIG-3 step 5).
		SkipStageConsumer: checkOnly,
		StageConsumer:     stageConsumer, StageSubject: stageSubject,
		Metrics: busMetrics, Logger: logger,
	}, natsx.RoleHost)
}

func hostMaxBytes(configured map[string]int64) map[string]int64 {
	aliases := map[string]string{
		"stream": store.KindStream, "data": store.KindData, "records": store.KindRecords,
		"aegis_proc": store.KindProc, "aegis_effects": store.KindEffects,
		"aegis_outbox": store.KindOutbox, "aegis_timers": store.KindTimers,
		"aegis_locks": store.KindLocks, "aegis_rate": store.KindRate,
		"aegis_registry": store.KindRegistry, "aegis_catalog": store.KindCatalog, "aegis_blobs": store.KindBlobs,
	}
	out := make(map[string]int64, len(configured))
	for name, value := range configured {
		if kind, ok := aliases[name]; ok {
			out[kind] = value
		}
	}
	return out
}

// resumeForceValues reads the commands settings of the shipped procedures
// directory (E-25 / F-166, amendment P-32): `aegis module resume` publishes
// its force reconciliation request with close_state, relink_state and
// relink_link_type from settings/commands.yaml, and a force request without
// them is refused by the gate and the run.
func resumeForceValues(cfg config.V2Config) (effectrt.ForceValues, error) {
	values := effectrt.ForceValues{}
	dir := ""
	if cfg.Host != nil {
		dir = cfg.Host.ProceduresDir
	}
	if dir == "" {
		return values, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, "settings", "commands.yaml"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			defaults := command.DefaultSettings()
			return effectrt.ForceValues{
				CloseState:     defaults.Close.State,
				RelinkState:    defaults.Relink.State,
				RelinkLinkType: defaults.Relink.LinkType,
			}, nil
		}
		return values, err
	}
	var opts command.ValidationOptions
	if cfg.Host != nil {
		opts.AllowedStates, opts.AllowedLinkTypes = cfg.Host.AllowedStates, cfg.Host.AllowedLinkTypes
	}
	settings, err := command.ParseSettings(raw, opts)
	if err != nil {
		return values, fmt.Errorf("module resume: commands settings: %w", err)
	}
	return effectrt.ForceValues{
		CloseState:     settings.Close.State,
		RelinkState:    settings.Relink.State,
		RelinkLinkType: settings.Relink.LinkType,
	}, nil
}

func runModuleResume(ctx context.Context, cfg config.V2Config, processType string, stdout io.Writer, logger *slog.Logger) error {
	conn, err := openV2Host(ctx, cfg, true, logger)
	if err != nil {
		return err
	}
	defer conn.Close()
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		return err
	}
	force, err := resumeForceValues(cfg)
	if err != nil {
		return err
	}
	result, err := host.ResumeModule(ctx, catalog, conn.BusV2(), processType, "", force)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, strings.TrimSpace(string(encoded)))
	return err
}
