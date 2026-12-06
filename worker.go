package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	DefaultWorkers       = 3
	DefaultQueueCapacity = 10

	// forceStopGrace bounds how long a forced shutdown waits for workers after
	// it has canceled every running analysis, so Shutdown can never hang.
	forceStopGrace = 2 * time.Second
)

var (
	ErrQueueFull       = errors.New("queue is full")
	ErrPoolStopped     = errors.New("worker pool is stopped")
	ErrPoolNotStarted  = errors.New("worker pool is not started")
	ErrPoolStarted     = errors.New("worker pool was already started")
	ErrShutdownTimeout = errors.New("shutdown deadline expired: unfinished analyses were canceled")
)

// workerPool is a fixed number of long-living workers that read analysis IDs
// from one bounded channel.
//
// Channel ownership: the pool creates jobs and only the pool closes it (in
// stopAccepting, exactly once). Senders go through trySubmit, which checks
// `stopped` under the same mutex that stopAccepting uses before closing, so a
// send can never happen after close → no "send on closed channel" panic.
//
// Contexts: ctx is the parent of every analysis context. It does NOT come from
// an HTTP request, so a finished or disconnected request never cancels an
// accepted analysis. ctx is canceled only by a forced shutdown (deadline
// expired), which stops all running analyses.
type workerPool struct {
	jobs    chan int // bounded queue of analysis IDs
	mu      sync.Mutex
	stopped bool
	wg      sync.WaitGroup
	ctx     context.Context
	cancel  context.CancelCauseFunc
	done    chan struct{} // closed when every worker has exited
}

func startPool(workers, capacity int, handle func(ctx context.Context, id int)) *workerPool {
	ctx, cancel := context.WithCancelCause(context.Background())
	p := &workerPool{
		jobs:   make(chan int, capacity),
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			// range ends only when jobs is closed AND empty, so every
			// accepted ID is handled before the worker exits.
			for id := range p.jobs {
				handle(p.ctx, id)
			}
		}()
	}
	go func() { // turns wg.Wait into a channel, so shutdown can select on it with a deadline
		p.wg.Wait()
		close(p.done)
	}()
	return p
}

// trySubmit never blocks: if the queue is full it returns ErrQueueFull.
func (p *workerPool) trySubmit(id int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return ErrPoolStopped
	}
	select {
	case p.jobs <- id:
		return nil
	default:
		return ErrQueueFull
	}
}

// stopAccepting rejects all future submissions and closes the queue. Workers
// still drain what is already in it. Safe to call more than once.
func (p *workerPool) stopAccepting() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.stopped {
		p.stopped = true
		close(p.jobs)
	}
}

// shutdown stops accepting new IDs and waits for the workers.
//
//   - Normal case: workers finish everything already accepted, then exit → nil.
//   - ctx expires first: the pool context is canceled, so running analyses stop
//     (marked Canceled) and queued ones are marked Canceled without processing.
//     Then it waits at most forceStopGrace for the workers and returns an error
//     that wraps ErrShutdownTimeout and ctx.Err().
//
// Safe to call more than once and from several goroutines.
func (p *workerPool) shutdown(ctx context.Context) error {
	p.stopAccepting() // unlocked before waiting: a blocked trySubmit must be able to return
	select {
	case <-p.done:
		p.cancel(nil) // release context resources; nothing is running any more
		return nil
	case <-ctx.Done():
	}
	p.cancel(ErrShutdownTimeout)
	select {
	case <-p.done:
		return errors.Join(ErrShutdownTimeout, ctx.Err())
	case <-time.After(forceStopGrace):
		return errors.Join(ErrShutdownTimeout, ctx.Err(),
			fmt.Errorf("workers still running %s after cancellation", forceStopGrace))
	}
}

// StartWorkers starts the worker pool. workers must be >= 2, capacity >= 1.
// A pool can be started only once (it cannot be restarted after Shutdown).
func (m *TaskManager) StartWorkers(workers, capacity int) error {
	if workers < 2 {
		return fmt.Errorf("need at least 2 workers, got %d", workers)
	}
	if capacity < 1 {
		return fmt.Errorf("queue capacity must be positive, got %d", capacity)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pool != nil {
		return ErrPoolStarted
	}
	m.pool = startPool(workers, capacity, m.runAnalysis)
	return nil
}

// Shutdown stops the pool: new submissions are rejected, already accepted
// analyses are finished, and the call returns after all workers have exited.
// It waits without a deadline (Checkpoint 2 behaviour). Calling it again is a no-op.
func (m *TaskManager) Shutdown() error {
	return m.ShutdownContext(context.Background())
}

// ShutdownContext is Shutdown with a deadline: if ctx expires before the
// accepted analyses are finished, they are canceled and an error wrapping
// ErrShutdownTimeout is returned.
func (m *TaskManager) ShutdownContext(ctx context.Context) error {
	m.mu.RLock()
	p := m.pool
	m.mu.RUnlock() // must not hold m.mu while waiting: workers need it to finish tasks
	if p == nil {
		return ErrPoolNotStarted
	}
	return p.shutdown(ctx)
}

// StopAccepting makes every later submission fail with ErrPoolStopped while
// the workers keep processing what was already accepted. It is the first step
// of shutdown; ShutdownContext then waits for the workers.
func (m *TaskManager) StopAccepting() {
	m.mu.RLock()
	p := m.pool
	m.mu.RUnlock()
	if p != nil {
		p.stopAccepting()
	}
}

// WorkersDone returns a channel that is closed when all workers have exited
// (nil if the pool was never started).
func (m *TaskManager) WorkersDone() <-chan struct{} {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.pool == nil {
		return nil
	}
	return m.pool.done
}

// runAnalysis is what each worker does with one ID taken from the queue.
func (m *TaskManager) runAnalysis(poolCtx context.Context, id int) {
	ctx, release, input, err := m.claim(poolCtx, id, Queued) // Queued → Processing (under the lock)
	if err != nil {
		// The analysis was canceled while it waited in the queue (CancelAnalysis
		// or forced shutdown). It is already in a final state: skip it.
		return
	}
	defer release()
	stats, procErr := m.processor.Process(ctx, input) // the slow part: NO lock held
	m.finish(ctx, id, stats, procErr)                 // Completed / Failed / TimedOut / Canceled
}
