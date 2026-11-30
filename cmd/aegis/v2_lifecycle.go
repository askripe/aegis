package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/host"
)

// roleService is the common lifecycle implemented by each independently
// composed role. Cross-role readiness is not a startup dependency.
type roleService interface {
	Start(context.Context) error
	Activate() error
	Ready() bool
	Live() bool
	Errors() <-chan error
	Stop(context.Context) error
}

// roleHTTPServer is implemented by ingress.Server. It owns role-specific drain.
type roleHTTPServer interface {
	Serve(net.Listener) error
	Shutdown(context.Context) error
	BeginDrain()
	// PublishTimeout is the deadline of one accepted publication; the HTTP
	// shutdown waits for in-flight publications within it (ING-8).
	PublishTimeout() time.Duration
}

type roleProcessOptions struct {
	AdminListen string
	HookListen  string
	Admin       http.Handler
	Ingress     roleHTTPServer
	Roles       []roleService
	Closers     []func()
	Drain       time.Duration
	// HTTPGrace is added to Drain for the HTTP shutdown only: the ingress
	// server spends Drain on its own drain timer and then waits for in-flight
	// publications within their deadlines (ING-8), so its budget is Drain plus
	// the publication deadline. The role stop keeps Drain.
	HTTPGrace time.Duration
	Logger    *slog.Logger
	// Listen is loopback- and test-injectable; nil uses net.Listen.
	Listen func(network, address string) (net.Listener, error)
}

// roleProcess coordinates listeners and terminal errors without merging role
// contracts. NATS connections are closed only after every role has drained.
type roleProcess struct {
	opts   roleProcessOptions
	logger *slog.Logger
	ready  atomic.Bool
	live   atomic.Bool
}

func newRoleProcess(opts roleProcessOptions) *roleProcess {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &roleProcess{opts: opts, logger: logger}
}

func (p *roleProcess) Ready() bool {
	if !p.ready.Load() {
		return false
	}
	for _, role := range p.opts.Roles {
		if !role.Ready() {
			return false
		}
	}
	return true
}

func (p *roleProcess) Live() bool { return p.live.Load() }

func (p *roleProcess) Run(ctx context.Context) (returnErr error) {
	p.live.Store(true)
	defer p.live.Store(false)
	started := make([]roleService, 0, len(p.opts.Roles))
	closeAll := func() {
		for i := len(p.opts.Closers) - 1; i >= 0; i-- {
			p.opts.Closers[i]()
		}
	}
	defer closeAll()
	failures := make(chan error, len(p.opts.Roles)+2)
	watch := func(role roleService) {
		// IF-22: read the failure channel once; a role whose Errors builds a
		// new merge per call would otherwise hand its single failure to a
		// discarded receiver.
		roleFailures := role.Errors()
		if roleFailures == nil {
			return
		}
		go func() {
			select {
			case <-ctx.Done():
			case err, ok := <-roleFailures:
				if ok && err != nil {
					failures <- err
				} else if !ok && ctx.Err() == nil {
					failures <- fmt.Errorf("role failure channel ended")
				}
			}
		}()
	}
	for _, role := range p.opts.Roles {
		if err := role.Start(ctx); err != nil {
			p.stopStarted(started)
			if ctx.Err() != nil {
				return host.ErrStoppedBeforeStart
			}
			return &host.StartError{Err: err}
		}
		started = append(started, role)
		watch(role)
	}
	listen := p.opts.Listen
	if listen == nil {
		listen = net.Listen
	}
	var adminListener, hookListener net.Listener
	var err error
	if p.opts.Admin != nil {
		adminListener, err = listen("tcp", p.opts.AdminListen)
		if err != nil {
			p.stopStarted(started)
			if ctx.Err() != nil {
				return host.ErrStoppedBeforeStart
			}
			return &host.StartError{Err: fmt.Errorf("roles: admin listen: %w", err)}
		}
	}
	if p.opts.Ingress != nil {
		hookListener, err = listen("tcp", p.opts.HookListen)
		if err != nil {
			if adminListener != nil {
				_ = adminListener.Close()
			}
			p.stopStarted(started)
			if ctx.Err() != nil {
				return host.ErrStoppedBeforeStart
			}
			return &host.StartError{Err: fmt.Errorf("roles: hook listen: %w", err)}
		}
	}

	adminDone := make(chan error, 1)
	var admin *http.Server
	if adminListener != nil {
		admin = &http.Server{
			Handler: p.opts.Admin, ReadHeaderTimeout: 10 * time.Second,
			DisableGeneralOptionsHandler: true,
			ErrorLog:                     log.New(roleErrorLog{logger: p.logger}, "", 0),
		}
		go func() { adminDone <- admin.Serve(adminListener) }()
		p.logger.Info("listening", "address", adminListener.Addr().String(), "role", "admin")
	}
	hookDone := make(chan error, 1)
	if hookListener != nil {
		go func() { hookDone <- p.opts.Ingress.Serve(hookListener) }()
		p.logger.Info("listening", "address", hookListener.Addr().String(), "role", "ingress")
	}
	for _, role := range started {
		if err := role.Activate(); err != nil {
			p.shutdownHTTPWithDrain(admin, adminDone, hookDone)
			p.stopStarted(started)
			if ctx.Err() != nil {
				return host.ErrStoppedBeforeStart
			}
			return &host.StartError{Err: err}
		}
	}
	p.ready.Store(true)
	defer p.ready.Store(false)

	var runErr error
	select {
	case <-ctx.Done():
		var stop core.Stop
		_ = errors.As(context.Cause(ctx), &stop)
		p.logger.Info("stopping", "signal", stop.Signal)
	case err := <-failures:
		runErr = &host.RunError{Err: err}
	case err := <-adminDone:
		if ctx.Err() == nil {
			runErr = &host.RunError{Err: fmt.Errorf("roles: admin HTTP serve: %w", err)}
			adminDone <- err
		}
	case err := <-hookDone:
		if ctx.Err() == nil {
			runErr = &host.RunError{Err: fmt.Errorf("roles: ingress HTTP serve: %w", err)}
			hookDone <- err
		}
	}

	drain := p.opts.Drain
	if drain == 0 {
		drain = 25 * time.Second
	}
	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), drain+p.opts.HTTPGrace)
	defer cancelHTTP()
	p.shutdownHTTP(httpCtx, admin, adminDone, hookDone)
	stopCtx, cancel := context.WithTimeout(context.Background(), drain)
	defer cancel()
	p.stopRoles(stopCtx, started)
	return runErr
}

func (p *roleProcess) shutdownHTTPWithDrain(admin *http.Server, adminDone, hookDone chan error) {
	drain := p.opts.Drain
	if drain == 0 {
		drain = 25 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), drain+p.opts.HTTPGrace)
	defer cancel()
	p.shutdownHTTP(ctx, admin, adminDone, hookDone)
}

func (p *roleProcess) shutdownHTTP(ctx context.Context, admin *http.Server, adminDone, hookDone chan error) {
	if p.opts.Ingress != nil {
		p.opts.Ingress.BeginDrain()
	}
	if admin != nil {
		if err := admin.Shutdown(ctx); err != nil {
			p.logger.Warn("HTTP shutdown", "error", err.Error())
			_ = admin.Close()
		}
		select {
		case <-adminDone:
		case <-ctx.Done():
		}
	}
	if p.opts.Ingress != nil {
		if err := p.opts.Ingress.Shutdown(ctx); err != nil && ctx.Err() == nil {
			p.logger.Warn("ingress shutdown", "error", err.Error())
		}
		select {
		case <-hookDone:
		case <-ctx.Done():
		}
	}
}

func (p *roleProcess) stopStarted(roles []roleService) {
	drain := p.opts.Drain
	if drain == 0 {
		drain = 25 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), drain)
	defer cancel()
	p.stopRoles(ctx, roles)
}

func (p *roleProcess) stopRoles(ctx context.Context, roles []roleService) {
	var wg sync.WaitGroup
	for _, role := range roles {
		wg.Add(1)
		go func(role roleService) {
			defer wg.Done()
			if err := role.Stop(ctx); err != nil && ctx.Err() == nil {
				p.logger.Warn("role stop failed", "error", err.Error())
			}
		}(role)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return
	case <-ctx.Done():
	}
	// F-1126 and F-1128 (EFC-16 and HST-6 as amended by P-155 and P-156,
	// owner answer E-73 to blockers F-1125 and F-1127): the stop context has
	// ended, but every role still bounds its own work after the drain (the
	// effector role its settlement and deregistration grace, the host its
	// post-drain grace); the process waits for them so the connections are
	// closed only after they returned. The record is P-157 (owner answer E-73
	// to blocker F-1133).
	p.logger.Info("roles settling after the drain")
	<-done
}

type roleErrorLog struct{ logger *slog.Logger }

func (l roleErrorLog) Write(p []byte) (int, error) {
	l.logger.Warn("HTTP server error", "error", strings.TrimSpace(string(p)))
	return len(p), nil
}
