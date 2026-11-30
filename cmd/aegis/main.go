// Command aegis reads the configured file and required secret environment
// variables, runs the core until SIGTERM or SIGINT, and writes JSON log records
// to stderr before returning the defined process status.
// See openspec/specs/process-lifecycle/design.md, "Implementation map".
// See openspec/specs/process-lifecycle/spec.md, IF-18, IF-20, and IF-21.
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
)

func main() {
	os.Exit(run(os.Args, os.Getenv, os.Stderr, core.Options{}))
}

// run is main without os.Exit. It returns the defined process status, replaces
// opts.Logger with the JSON logger on stderr, and keeps the other options for tests.
// See openspec/specs/process-lifecycle/spec.md, IF-20 and IF-21.
func run(args []string, getenv func(string) string, stderr io.Writer, opts core.Options) int {
	lg := slog.New(slog.NewJSONHandler(stderr, nil))
	opts.Logger = lg

	fs := flag.NewFlagSet("aegis", flag.ContinueOnError)
	fs.SetOutput(io.Discard) // The structured "start failed" record carries flag errors.
	path := fs.String("config", config.DefaultPath, "path of aegis.yaml")
	roles := fs.String("roles", "", "comma-separated v2 roles: ingress,host,effector:<target>")
	if err := fs.Parse(args[1:]); err != nil {
		lg.Error("start failed", "error", "command line: "+err.Error())
		return 1
	}
	if *roles != "" || fs.NArg() > 0 {
		return runV2CLI(*roles, fs.Args(), *path, getenv, os.Stdout, lg)
	}
	cfg, err := config.Load(*path, getenv)
	if err != nil {
		lg.Error("start failed", "error", err.Error())
		return 1
	}

	// Signal handling starts after configuration loading, so an earlier signal
	// keeps the operating system's default action.
	// See openspec/specs/process-lifecycle/spec.md, IF-21.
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

	err = core.Run(ctx, cfg, opts)
	var runErr *core.RunError
	switch {
	case err == nil:
		lg.Info("stopped")
		return 0
	case errors.Is(err, core.ErrStoppedBeforeStart):
		lg.Info("stopped before start completed", "signal", <-stopped)
		return 0
	case errors.As(err, &runErr):
		lg.Error("stopped on error", "error", err.Error())
		return 1
	default:
		lg.Error("start failed", "error", err.Error())
		return 1
	}
}

// signalName returns the stable signal name used by structured process records.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
func signalName(s os.Signal) string {
	switch s {
	case syscall.SIGTERM:
		return "SIGTERM"
	case syscall.SIGINT:
		return "SIGINT"
	default:
		return s.String()
	}
}
