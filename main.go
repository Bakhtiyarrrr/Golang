package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		if err := serveMain(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "Error:", err)
			os.Exit(1)
		}
		return
	}
	// No arguments: the console menu from Checkpoints 1 and 2.
	if err := runCLI(os.Stdin, os.Stdout); err != nil && !errors.Is(err, io.EOF) {
		fmt.Fprintln(os.Stderr, "Error:", err)
	}
}

// serveMain runs the HTTP API until Ctrl+C or SIGTERM.
func serveMain(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	addr := fs.String("addr", ":8080", "listen address")
	workers := fs.Int("workers", DefaultWorkers, "number of worker goroutines (>= 2)")
	queue := fs.Int("queue", DefaultQueueCapacity, "task queue capacity")
	taskTimeout := fs.Duration("task-timeout", DefaultProcessTimeout, "default processing timeout per task")
	shutdownTimeout := fs.Duration("shutdown-timeout", 10*time.Second, "max time to wait for graceful shutdown")
	stepDelay := fs.Duration("step-delay", 0, "simulated work per to-do item (demo of timeouts/cancellation), e.g. 200ms")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *shutdownTimeout <= 0 {
		return errors.New("shutdown-timeout must be positive")
	}

	logger := log.New(os.Stderr, "[sis] ", log.LstdFlags)
	m := NewTaskManager()
	m.processor = ProgressProcessor{StepDelay: *stepDelay}
	if err := m.SetProcessTimeout(*taskTimeout); err != nil {
		return err
	}
	if err := m.StartWorkers(*workers, *queue); err != nil {
		return err
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		_ = m.Shutdown()
		return err
	}
	logger.Printf("worker pool: %d workers, queue capacity %d, task timeout %s", *workers, *queue, *taskTimeout)

	// ctx is canceled on the first Ctrl+C / SIGTERM; that starts graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runServer(ctx, ln, m, *shutdownTimeout, logger.Printf)
}
