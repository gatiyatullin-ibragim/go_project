package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"time"
)

type Config struct {
	Addr            string
	Pool            PoolConfig
	ShutdownTimeout time.Duration
}

func DefaultConfig() Config {
	return Config{
		Addr: ":8080",
		Pool: PoolConfig{
			Workers:       4,
			QueueCapacity: 100,
			TaskTimeout:   10 * time.Second,
		},
		ShutdownTimeout: 15 * time.Second,
	}
}

// App owns the HTTP server and the worker pool.
type App struct {
	cfg    Config
	proc   *Processor
	server *http.Server
	logger *log.Logger
}

func NewApp(cfg Config, logger *log.Logger) (*App, error) {
	if cfg.ShutdownTimeout <= 0 {
		return nil, errors.New("shutdown timeout must be positive")
	}
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	repo := NewMemoryTaskRepository()
	proc, err := NewProcessor(repo)
	if err != nil {
		return nil, err
	}
	if err := proc.Start(cfg.Pool); err != nil {
		return nil, err
	}
	api := NewServer(proc, repo, logger)
	return &App{
		cfg:  cfg,
		proc: proc,
		server: &http.Server{
			Handler:           api.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       60 * time.Second,
		},
		logger: logger,
	}, nil
}

// Serve serves HTTP on ln until ctx is canceled (for example by SIGINT), then
// shuts everything down gracefully within cfg.ShutdownTimeout.
func (a *App) Serve(ctx context.Context, ln net.Listener) error {
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- a.server.Serve(ln)
	}()
	a.logger.Printf("listening on %s", ln.Addr())

	var runErr error
	select {
	case err := <-serveErr:
		// The server stopped on its own: still shut down the pool.
		runErr = fmt.Errorf("http server: %w", err)
		serveErr = nil
	case <-ctx.Done():
		a.logger.Printf("shutdown signal received")
	}
	return errors.Join(runErr, a.shutdown(serveErr))
}

// shutdown runs in this order, under one deadline:
//  1. the HTTP server closes its listener (no new requests, so no new tasks)
//     and waits for the requests in progress;
//  2. the worker pool stops accepting tasks, drains the queue and waits for
//     its workers. If the deadline expires, the remaining tasks are canceled
//     and marked FAILED.
func (a *App) shutdown(serveErr <-chan error) error {
	ctx, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownTimeout)
	defer cancel()

	var errs []error
	if err := a.server.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
		_ = a.server.Close()
	}
	if serveErr != nil {
		if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
			errs = append(errs, fmt.Errorf("http server: %w", err))
		}
	}
	if err := a.proc.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}

	if err := errors.Join(errs...); err != nil {
		a.logger.Printf("shutdown finished with errors: %v", err)
		return err
	}
	a.logger.Printf("shutdown complete: all accepted tasks finished")
	return nil
}
