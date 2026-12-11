package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg := DefaultConfig()
	fs := flag.NewFlagSet("logstream", flag.ContinueOnError)
	fs.StringVar(&cfg.Addr, "addr", cfg.Addr, "HTTP listen address")
	fs.IntVar(&cfg.Pool.Workers, "workers", cfg.Pool.Workers, "number of workers (at least 2)")
	fs.IntVar(&cfg.Pool.QueueCapacity, "queue", cfg.Pool.QueueCapacity, "task queue capacity")
	fs.DurationVar(&cfg.Pool.TaskTimeout, "task-timeout", cfg.Pool.TaskTimeout, "maximum processing time per task (0 = none)")
	fs.DurationVar(&cfg.Pool.LineCost, "line-cost", cfg.Pool.LineCost, "simulated processing time per log line")
	fs.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", cfg.ShutdownTimeout, "maximum time to wait for a graceful shutdown")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil // -h / -help: usage is already printed
		}
		return err
	}

	logger := log.New(os.Stderr, "logstream: ", log.LstdFlags)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	app, err := NewApp(cfg, logger)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		// The pool is already running: stop it before returning.
		_ = app.proc.Stop()
		return err
	}
	return app.Serve(ctx, ln)
}
