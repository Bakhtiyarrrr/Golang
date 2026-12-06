package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// Checkpoint 3: context cancellation, timeouts and graceful shutdown
// (requirements 9–12 of the specification).

// lateProcessor ignores cancellation until the deadline and then returns a
// "successful" result anyway. Such a late result must not be trusted.
type lateProcessor struct{}

func (lateProcessor) Process(ctx context.Context, input []Todo) (Statistics, error) {
	<-ctx.Done()
	return calculateStatistics(input), nil
}

var oneTodo = []Todo{{Name: "Study contexts"}}

// ---------- 9. cancellation ----------

func TestCancelRunningAndQueuedTasks(t *testing.T) {
	bp := newBlockingProcessor()
	m, _, ts := newAPI(t, bp, 2, 5)
	running1 := postTask(t, ts, validTaskBody)
	running2 := postTask(t, ts, validTaskBody)
	waitStarted(t, bp, 2)
	queued := postTask(t, ts, validTaskBody)

	// Queued → Canceled at once (200); the worker must skip it later.
	code, _, data := do(t, http.MethodPost, fmt.Sprintf("%s/tasks/%d/cancel", ts.URL, queued.ID), "")
	if code != http.StatusOK || decodeTask(t, data).Status != Canceled {
		t.Fatalf("cancel queued = %d %s, want 200 Canceled", code, data)
	}

	// Processing → cancellation is requested (202); the worker finishes it as Canceled.
	code, _, data = do(t, http.MethodPost, fmt.Sprintf("%s/tasks/%d/cancel", ts.URL, running1.ID), "")
	if code != http.StatusAccepted {
		t.Fatalf("cancel running = %d %s, want 202", code, data)
	}
	a := waitDone(t, m, running1.ID)
	if a.Status != Canceled || a.Result != nil || !strings.Contains(a.Error, ErrCanceledByUser.Error()) {
		t.Fatalf("canceled task: %+v", a)
	}

	// Final tasks cannot be canceled again.
	code, _, _ = do(t, http.MethodPost, fmt.Sprintf("%s/tasks/%d/cancel", ts.URL, running1.ID), "")
	if code != http.StatusConflict {
		t.Fatalf("second cancel = %d, want 409", code)
	}

	// The other running task is not affected.
	bp.releaseAll()
	if a := waitDone(t, m, running2.ID); a.Status != Completed {
		t.Fatalf("other task = %s, want Completed", a.Status)
	}

	// After shutdown every worker has passed the canceled queued ID: it was
	// never processed and stayed Canceled.
	if err := m.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if s := status(t, m, queued.ID); s != Canceled {
		t.Fatalf("queued task = %s, want Canceled", s)
	}
	if extra := len(bp.started); extra != 0 {
		t.Fatalf("processor ran %d more times; the canceled queued task must be skipped", extra)
	}
}

func TestCancelPendingAnalysis(t *testing.T) {
	m := newPool(t, ProgressProcessor{}, 2, 5)
	id := createAnalyses(t, m, 1)[0]
	if st, err := m.CancelAnalysis(id); err != nil || st != Canceled {
		t.Fatalf("CancelAnalysis = %s, %v", st, err)
	}
	if err := m.SubmitAnalysis(id); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("submit canceled analysis: %v, want ErrInvalidState", err)
	}
	if a, err := m.WaitAnalysis(id); err != nil || a.Status != Canceled {
		t.Fatalf("WaitAnalysis = %+v, %v", a, err) // done channel was closed: no hang
	}
	if _, err := m.CancelAnalysis(999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
}

// Canceling a wait stops only the waiting, not the analysis.
func TestWaitAnalysisContextCancellation(t *testing.T) {
	bp := newBlockingProcessor()
	m := newPool(t, bp, 2, 5)
	task, err := m.SubmitNewAnalysis(oneTodo, 0)
	if err != nil {
		t.Fatal(err)
	}
	waitStarted(t, bp, 1)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.WaitAnalysisContext(ctx, task.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitAnalysisContext = %v, want context.Canceled", err)
	}
	if s := status(t, m, task.ID); s != Processing {
		t.Fatalf("status = %s, want Processing", s)
	}
	bp.releaseAll()
	if a := waitDone(t, m, task.ID); a.Status != Completed {
		t.Fatalf("status = %s", a.Status)
	}
}

// ---------- 10. timeouts ----------

func TestProcessingTimeoutViaHTTP(t *testing.T) {
	bp := newBlockingProcessor() // never released for the first task
	m, _, ts := newAPI(t, bp, 2, 5)

	created := postTask(t, ts, `{"todos":[{"name":"slow"}],"timeout_ms":50}`)
	if created.TimeoutMS != 50 {
		t.Fatalf("timeout_ms = %d", created.TimeoutMS)
	}
	got := getTask(t, ts, created.ID, "5s")
	if got.Status != TimedOut || got.Result != nil || !strings.Contains(got.Error, "timed out") {
		t.Fatalf("got %+v, want TimedOut without result", got)
	}

	// The worker is free again (no stuck goroutine): the next task completes.
	next := postTask(t, ts, validTaskBody)
	waitStarted(t, bp, 2) // the timed-out run + this one
	bp.releaseAll()
	if a := waitDone(t, m, next.ID); a.Status != Completed {
		t.Fatalf("next task = %s", a.Status)
	}
}

func TestLateResultAfterTimeoutIsNotCompleted(t *testing.T) {
	m := newPool(t, lateProcessor{}, 2, 5)
	if err := m.SetProcessTimeout(20 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	task, err := m.SubmitNewAnalysis(oneTodo, 0)
	if err != nil {
		t.Fatal(err)
	}
	a := waitDone(t, m, task.ID)
	if a.Status != TimedOut || a.Result != nil {
		t.Fatalf("got %s %+v, want TimedOut without result", a.Status, a.Result)
	}
}

func TestSynchronousProcessingTimeout(t *testing.T) {
	m := NewTaskManager() // Checkpoint 1 path: no worker pool
	m.processor = lateProcessor{}
	if err := m.SetProcessTimeout(20 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, err := m.AddTask("x"); err != nil {
		t.Fatal(err)
	}
	id, _ := m.CreateAnalysis()
	if err := m.ProcessAnalysis(id); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ProcessAnalysis = %v, want DeadlineExceeded", err)
	}
	if s := status(t, m, id); s != TimedOut {
		t.Fatalf("status = %s", s)
	}
	for _, bad := range []time.Duration{0, -time.Second, 2 * MaxProcessTimeout} {
		if err := m.SetProcessTimeout(bad); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("SetProcessTimeout(%s) = %v", bad, err)
		}
	}
}

// ProgressProcessor itself stops when its context is canceled.
func TestProgressProcessorRespectsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (ProgressProcessor{}).Process(ctx, oneTodo); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx: %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	slow := ProgressProcessor{StepDelay: time.Hour}
	if _, err := slow.Process(ctx, oneTodo); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline: %v", err)
	}
}

// ---------- 11. graceful shutdown and worker termination ----------

// syncLog lets a test wait for a specific log line of runServer.
func syncLog(t *testing.T) (func(string, ...any), func(part string)) {
	lines := make(chan string, 100)
	logf := func(format string, args ...any) { lines <- fmt.Sprintf(format, args...) }
	waitFor := func(part string) {
		t.Helper()
		for {
			select {
			case l := <-lines:
				if strings.Contains(l, part) {
					return
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("log line %q not seen", part)
			}
		}
	}
	return logf, waitFor
}

func TestGracefulShutdownFinishesAcceptedTasks(t *testing.T) {
	bp := newBlockingProcessor()
	m := newPool(t, bp, 2, 5)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + ln.Addr().String()
	logf, waitLog := syncLog(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runServer(ctx, ln, m, 5*time.Second, logf) }()

	var ids []int
	for i := 0; i < 3; i++ { // 2 processing + 1 queued
		resp, err := http.Post(base+"/tasks", "application/json", strings.NewReader(validTaskBody))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, decodeTask(t, mustRead(t, resp)).ID)
	}
	waitStarted(t, bp, 2)

	cancel() // like Ctrl+C
	waitLog("new tasks are rejected")

	// 12. New submissions are rejected once shutdown has begun.
	if _, err := m.SubmitNewAnalysis(oneTodo, 0); !errors.Is(err, ErrPoolStopped) {
		t.Fatalf("submit during shutdown = %v, want ErrPoolStopped", err)
	}
	if resp, err := http.Post(base+"/tasks", "application/json", strings.NewReader(validTaskBody)); err == nil {
		resp.Body.Close() // listener may still be open for a moment; then it must be 503
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("POST during shutdown = %d, want 503 or refused connection", resp.StatusCode)
		}
	}

	// Accepted tasks are still running, so the server must not have exited.
	select {
	case err := <-done:
		t.Fatalf("runServer returned before accepted tasks finished: %v", err)
	default:
	}

	bp.releaseAll()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runServer = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runServer did not return")
	}
	for _, id := range ids {
		if s := status(t, m, id); s != Completed {
			t.Fatalf("task %d = %s after graceful shutdown, want Completed", id, s)
		}
	}
	select {
	case <-m.WorkersDone(): // all worker goroutines exited
	default:
		t.Fatal("workers are still running after shutdown")
	}
	if _, err := http.Get(base + "/health"); err == nil {
		t.Fatal("server still accepts connections after shutdown")
	}
}

func TestShutdownTimeoutCancelsUnfinishedTasks(t *testing.T) {
	bp := newBlockingProcessor() // never released: tasks would run forever
	m := newPool(t, bp, 2, 5)
	var ids []int
	for i := 0; i < 4; i++ { // 2 processing + 2 queued
		task, err := m.SubmitNewAnalysis(oneTodo, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
	}
	waitStarted(t, bp, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := m.ShutdownContext(ctx)
	if !errors.Is(err, ErrShutdownTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ShutdownContext = %v, want ErrShutdownTimeout", err)
	}
	for _, id := range ids {
		a, _ := m.GetAnalysis(id)
		if a.Status != Canceled || a.Result != nil || !strings.Contains(a.Error, "shutdown") {
			t.Fatalf("task %d = %s %q, want Canceled by shutdown", id, a.Status, a.Error)
		}
	}
	select {
	case <-m.WorkersDone():
	default:
		t.Fatal("workers did not terminate after forced shutdown")
	}
	if _, err := m.SubmitNewAnalysis(oneTodo, 0); !errors.Is(err, ErrPoolStopped) {
		t.Fatalf("submit after shutdown = %v", err)
	}
	if err := m.ShutdownContext(context.Background()); err != nil { // repeated call is safe
		t.Fatalf("second shutdown = %v", err)
	}
}

func TestRunServerReportsShutdownTimeout(t *testing.T) {
	bp := newBlockingProcessor()
	m := newPool(t, bp, 2, 5)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	logf, _ := syncLog(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runServer(ctx, ln, m, 100*time.Millisecond, logf) }()

	resp, err := http.Post("http://"+ln.Addr().String()+"/tasks", "application/json", strings.NewReader(validTaskBody))
	if err != nil {
		t.Fatal(err)
	}
	id := decodeTask(t, mustRead(t, resp)).ID
	waitStarted(t, bp, 1)

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("runServer = %v, want ErrShutdownTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runServer hung despite the shutdown timeout")
	}
	if s := status(t, m, id); s != Canceled { // never reported as Completed
		t.Fatalf("task = %s, want Canceled", s)
	}
}
