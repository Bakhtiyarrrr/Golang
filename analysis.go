package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Analysis lifecycle:
//
//	Pending ──SubmitAnalysis──► Queued ──worker──► Processing ──► Completed
//	   │                          │                    ├────────► Failed
//	   │                          │                    ├────────► TimedOut  (deadline expired)
//	   │                          │                    └────────► Canceled  (CancelAnalysis / forced shutdown)
//	   ├──────────────────────────┴──CancelAnalysis──► Canceled
//	   └──ProcessAnalysis (synchronous, CP1)──► Processing ──► Completed / Failed / TimedOut
const (
	Pending    = "Pending"    // created, not submitted yet
	Queued     = "Queued"     // accepted into the bounded queue, waiting for a worker
	Processing = "Processing" // a worker (or ProcessAnalysis) is calculating it
	Completed  = "Completed"  // result is stored
	Failed     = "Failed"     // processing returned an error; no result
	Canceled   = "Canceled"   // canceled before or during processing; no result
	TimedOut   = "TimedOut"   // processing deadline expired; no result
)

const (
	DefaultProcessTimeout = 5 * time.Second // per-analysis processing deadline
	MaxProcessTimeout     = time.Minute
	MaxAnalysisItems      = 10000
)

var (
	ErrNotFound       = errors.New("not found")
	ErrInvalidState   = errors.New("invalid state")
	ErrInvalidInput   = errors.New("invalid input")
	ErrCanceledByUser = errors.New("canceled by user")
)

type Statistics struct {
	Total          int     `json:"total"`
	Completed      int     `json:"completed"`
	NotCompleted   int     `json:"not_completed"`
	CompletionRate float64 `json:"completion_rate"`
}

// AnalysisTask is one unit of work: a snapshot of the to-do list plus its result.
type AnalysisTask struct {
	ID      int
	Input   []Todo // snapshot; never modified after creation
	Status  string
	Result  *Statistics
	Error   string        // set when Status is Failed, Canceled or TimedOut
	Timeout time.Duration // processing deadline of this analysis

	// done is closed exactly once, by the goroutine that moves the analysis
	// into a final state (Completed, Failed, Canceled, TimedOut).
	// WaitAnalysis waits on it.
	done chan struct{}
	// cancel is set only while the analysis is Processing. CancelAnalysis
	// calls it to stop the running Processor.
	cancel context.CancelCauseFunc
}

// isFinal reports whether status is one of the final states.
func isFinal(status string) bool {
	switch status {
	case Completed, Failed, Canceled, TimedOut:
		return true
	}
	return false
}

// Processor performs the domain calculation. It works only with its input and
// does not touch shared data, so it can run without holding any lock.
// It must return promptly with ctx.Err() when ctx is canceled.
type Processor interface {
	Process(ctx context.Context, input []Todo) (Statistics, error)
}

// ProgressProcessor calculates progress statistics. StepDelay simulates slow
// work per to-do item (0 in tests, configurable with `serve -step-delay`), so
// cancellation and timeouts can be observed by hand.
type ProgressProcessor struct {
	StepDelay time.Duration
}

func (p ProgressProcessor) Process(ctx context.Context, input []Todo) (Statistics, error) {
	if len(input) == 0 {
		return Statistics{}, errors.New("cannot analyze an empty to-do list")
	}
	stats := Statistics{Total: len(input)}
	for _, task := range input {
		if err := ctx.Err(); err != nil { // canceled or deadline expired: stop early
			return Statistics{}, err
		}
		if p.StepDelay > 0 {
			timer := time.NewTimer(p.StepDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return Statistics{}, ctx.Err()
			case <-timer.C:
			}
		}
		if task.IsCompleted {
			stats.Completed++
		}
	}
	return withRates(stats), nil
}

func calculateStatistics(tasks []Todo) Statistics {
	stats := Statistics{Total: len(tasks)}
	for _, task := range tasks {
		if task.IsCompleted {
			stats.Completed++
		}
	}
	return withRates(stats)
}

func withRates(stats Statistics) Statistics {
	stats.NotCompleted = stats.Total - stats.Completed
	if stats.Total > 0 {
		stats.CompletionRate = float64(stats.Completed) / float64(stats.Total) * 100
	}
	return stats
}

// normalizeInput validates analysis input coming from outside (HTTP) and
// returns a clean copy with names trimmed and IDs 1..n.
func normalizeInput(input []Todo) ([]Todo, error) {
	if len(input) == 0 {
		return nil, fmt.Errorf("%w: to-do list must not be empty", ErrInvalidInput)
	}
	if len(input) > MaxAnalysisItems {
		return nil, fmt.Errorf("%w: at most %d to-dos per analysis", ErrInvalidInput, MaxAnalysisItems)
	}
	out := make([]Todo, len(input))
	for i, t := range input {
		name := strings.TrimSpace(t.Name)
		if name == "" {
			return nil, fmt.Errorf("%w: to-do #%d has an empty name", ErrInvalidInput, i+1)
		}
		out[i] = Todo{ID: i + 1, Name: name, IsCompleted: t.IsCompleted}
	}
	return out, nil
}

// SetProcessTimeout changes the default processing deadline for new analyses.
func (m *TaskManager) SetProcessTimeout(d time.Duration) error {
	if d <= 0 || d > MaxProcessTimeout {
		return fmt.Errorf("%w: process timeout must be in (0, %s]", ErrInvalidInput, MaxProcessTimeout)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.processTimeout = d
	return nil
}

// CreateAnalysis stores a new Pending analysis with a snapshot of the current to-do list.
func (m *TaskManager) CreateAnalysis() (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	input := m.listTasksLocked() // a snapshot: later edits cannot change this input
	if len(input) == 0 {
		return 0, errors.New("add at least one task before analyzing")
	}
	m.nextAnalysisID++
	id := m.nextAnalysisID
	m.analyses[id] = &AnalysisTask{ID: id, Input: input, Status: Pending, Timeout: m.processTimeout, done: make(chan struct{})}
	return id, nil
}

// SubmitNewAnalysis validates input, creates an analysis and puts it into the
// worker queue in ONE critical section. If the queue is full or the pool is
// stopped nothing is stored, so rejected HTTP requests leave no garbage.
// input == nil means "snapshot the saved to-do list". timeout == 0 means the
// default processing timeout. Returns a copy in state Queued.
func (m *TaskManager) SubmitNewAnalysis(input []Todo, timeout time.Duration) (AnalysisTask, error) {
	if timeout < 0 || timeout > MaxProcessTimeout {
		return AnalysisTask{}, fmt.Errorf("%w: timeout must be between 0 and %s", ErrInvalidInput, MaxProcessTimeout)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if input == nil {
		input = m.listTasksLocked()
	}
	snapshot, err := normalizeInput(input)
	if err != nil {
		return AnalysisTask{}, err
	}
	if timeout == 0 {
		timeout = m.processTimeout
	}
	if m.pool == nil {
		return AnalysisTask{}, ErrPoolNotStarted
	}
	id := m.nextAnalysisID + 1
	if err := m.pool.trySubmit(id); err != nil {
		return AnalysisTask{}, err // queue full or pool stopped: nothing is stored
	}
	// A worker may already hold this id, but it needs m.mu to claim it, so it
	// sees the stored Queued task only after we unlock.
	m.nextAnalysisID = id
	task := &AnalysisTask{ID: id, Input: snapshot, Status: Queued, Timeout: timeout, done: make(chan struct{})}
	m.analyses[id] = task
	return copyAnalysis(task), nil
}

// ProcessAnalysis processes a Pending analysis synchronously in the caller's
// goroutine (Checkpoint 1 behaviour, kept for compatibility). It uses the same
// claim/finish steps as the workers, so it can never process an analysis that
// a worker has already taken.
func (m *TaskManager) ProcessAnalysis(id int) error {
	ctx, release, input, err := m.claim(context.Background(), id, Pending)
	if err != nil {
		return err
	}
	defer release()
	stats, procErr := m.processor.Process(ctx, input)
	m.finish(ctx, id, stats, procErr)
	if procErr == nil && ctx.Err() != nil {
		procErr = context.Cause(ctx)
	}
	return procErr
}

// claim atomically checks that the analysis is in state `from` and moves it to
// Processing. Check and change happen under one lock, so two goroutines can
// never both claim the same analysis.
//
// It also creates the processing context:
//
//	parent (pool context, NOT an HTTP request context)
//	  └─ WithCancelCause  → CancelAnalysis can stop this one analysis
//	       └─ WithTimeout → processing deadline (task.Timeout)
//
// If parent is already canceled (forced shutdown), a Queued analysis is
// marked Canceled without being processed.
// The returned release func must be called after finish.
func (m *TaskManager) claim(parent context.Context, id int, from string) (context.Context, func(), []Todo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.analyses[id]
	if !ok {
		return nil, nil, nil, fmt.Errorf("analysis with ID %d %w", id, ErrNotFound)
	}
	if task.Status != from {
		return nil, nil, nil, fmt.Errorf("%w: analysis %d cannot be processed in state %s", ErrInvalidState, id, task.Status)
	}
	if parent.Err() != nil {
		task.Status = Canceled
		task.Error = "canceled before processing: " + context.Cause(parent).Error()
		close(task.done)
		return nil, nil, nil, fmt.Errorf("analysis %d: %w", id, context.Cause(parent))
	}
	ctx, cancelCause := context.WithCancelCause(parent)
	ctx, cancelTimeout := context.WithTimeout(ctx, task.Timeout)
	task.cancel = cancelCause
	task.Status = Processing
	release := func() { // stops the timer and frees the contexts
		cancelTimeout()
		cancelCause(nil)
	}
	return ctx, release, task.Input, nil // Input is never modified: safe without the lock
}

// finish stores the outcome and wakes everyone waiting in WaitAnalysis.
// The context is checked FIRST: if it was canceled or its deadline expired,
// the analysis is never marked Completed, even if the processor returned a
// result (a late result is not trusted).
func (m *TaskManager) finish(ctx context.Context, id int, stats Statistics, procErr error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.analyses[id] // exists: analyses are never deleted
	task.cancel = nil
	switch {
	case ctx.Err() != nil:
		cause := context.Cause(ctx)
		if errors.Is(cause, context.DeadlineExceeded) {
			task.Status = TimedOut
			task.Error = fmt.Sprintf("processing timed out after %s", task.Timeout)
		} else {
			task.Status = Canceled
			task.Error = "canceled during processing: " + cause.Error()
		}
	case procErr != nil:
		task.Status = Failed
		task.Error = procErr.Error()
	default:
		task.Result = &stats // writes only into its own task, never into another one
		task.Status = Completed
	}
	close(task.done) // only the claimer reaches here → closed exactly once
}

// CancelAnalysis cancels one analysis and returns its state right after the call.
//   - Pending / Queued: becomes Canceled immediately. A Queued ID stays in the
//     channel, but the worker's claim sees Canceled and skips it.
//   - Processing: the analysis context is canceled; the worker stops the
//     processor and marks it Canceled (asynchronously, so Processing is returned).
//   - final states: ErrInvalidState.
func (m *TaskManager) CancelAnalysis(id int) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.analyses[id]
	if !ok {
		return "", fmt.Errorf("analysis with ID %d %w", id, ErrNotFound)
	}
	switch task.Status {
	case Pending, Queued:
		task.Status = Canceled
		task.Error = "canceled before processing: " + ErrCanceledByUser.Error()
		close(task.done)
		return Canceled, nil
	case Processing:
		task.cancel(ErrCanceledByUser) // safe to call more than once
		return Processing, nil
	default:
		return task.Status, fmt.Errorf("%w: analysis %d is already %s", ErrInvalidState, id, task.Status)
	}
}

// SubmitAnalysis puts a Pending analysis into the worker queue and returns
// immediately, without waiting for processing.
//
// The state check, the queue send and the state change happen under one lock,
// so the same analysis cannot be submitted twice. The send is non-blocking
// (see workerPool.trySubmit), so holding the lock here is short.
func (m *TaskManager) SubmitAnalysis(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.analyses[id]
	if !ok {
		return fmt.Errorf("analysis with ID %d %w", id, ErrNotFound)
	}
	if task.Status != Pending {
		return fmt.Errorf("%w: analysis %d is %s; only Pending analyses can be submitted", ErrInvalidState, id, task.Status)
	}
	if m.pool == nil {
		return ErrPoolNotStarted
	}
	if err := m.pool.trySubmit(id); err != nil {
		return err // queue full or pool stopped: the analysis stays Pending
	}
	// A worker may already hold this id, but it needs m.mu to claim it,
	// so it will see Queued only after we unlock.
	task.Status = Queued
	return nil
}

// WaitAnalysis blocks until a submitted analysis reaches a final state and returns it.
func (m *TaskManager) WaitAnalysis(id int) (AnalysisTask, error) {
	return m.WaitAnalysisContext(context.Background(), id)
}

// WaitAnalysisContext is WaitAnalysis that gives up when ctx is done.
// Giving up only stops WAITING: the analysis itself keeps running.
func (m *TaskManager) WaitAnalysisContext(ctx context.Context, id int) (AnalysisTask, error) {
	m.mu.RLock()
	task, ok := m.analyses[id]
	if !ok {
		m.mu.RUnlock()
		return AnalysisTask{}, fmt.Errorf("analysis with ID %d %w", id, ErrNotFound)
	}
	if task.Status == Pending {
		m.mu.RUnlock()
		return AnalysisTask{}, fmt.Errorf("%w: analysis %d is Pending and was not submitted", ErrInvalidState, id)
	}
	done := task.done
	m.mu.RUnlock() // never wait while holding the lock: the worker needs it to finish

	select {
	case <-done:
		return m.GetAnalysis(id)
	case <-ctx.Done():
		return AnalysisTask{}, ctx.Err()
	}
}

func (m *TaskManager) GetAnalysis(id int) (AnalysisTask, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	task, ok := m.analyses[id]
	if !ok {
		return AnalysisTask{}, fmt.Errorf("analysis with ID %d %w", id, ErrNotFound)
	}
	return copyAnalysis(task), nil
}

func (m *TaskManager) ListAnalyses() []AnalysisTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]AnalysisTask, 0, len(m.analyses))
	for _, task := range m.analyses {
		result = append(result, copyAnalysis(task))
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// copyAnalysis returns a deep copy, so callers never share memory with the
// stored task (a worker may update it later). Caller must hold m.mu.
func copyAnalysis(task *AnalysisTask) AnalysisTask {
	c := *task
	c.Input = append([]Todo(nil), task.Input...)
	if task.Result != nil {
		r := *task.Result
		c.Result = &r
	}
	c.done = nil
	c.cancel = nil
	return c
}
