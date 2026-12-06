package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

const (
	maxBodyBytes = 1 << 20 // 1 MiB per request body
	maxWait      = 30 * time.Second
)

// Server is the HTTP API. Handlers never process analyses themselves: they
// only validate input, put work into the worker pool and read stored state.
type Server struct {
	m   *TaskManager
	mux *http.ServeMux

	// stopCtx is canceled by BeginShutdown. After that new submissions get
	// 503, and long-polling GET requests return at once so that
	// http.Server.Shutdown does not wait for them.
	stopCtx context.Context
	stop    context.CancelFunc
}

func NewServer(m *TaskManager) *Server {
	s := &Server{m: m, mux: http.NewServeMux()}
	s.stopCtx, s.stop = context.WithCancel(context.Background())

	s.mux.HandleFunc("POST /tasks", s.createTask)
	s.mux.HandleFunc("GET /tasks", s.listTasks)
	s.mux.HandleFunc("GET /tasks/{id}", s.getTask)
	s.mux.HandleFunc("POST /tasks/{id}/cancel", s.cancelTask)
	s.mux.HandleFunc("POST /todos", s.createTodo)
	s.mux.HandleFunc("GET /todos", s.listTodos)
	s.mux.HandleFunc("POST /todos/{id}/complete", s.completeTodo)
	s.mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		if s.shuttingDown() {
			writeError(w, http.StatusServiceUnavailable, "shutting down")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

// BeginShutdown makes the API reject new submissions. Safe to call more than once.
func (s *Server) BeginShutdown() { s.stop() }

func (s *Server) shuttingDown() bool { return s.stopCtx.Err() != nil }

// ---------- JSON shapes ----------

type createTaskRequest struct {
	// Todos is the analysis input. If the field is omitted, the saved to-do
	// list (POST /todos) is used. An empty array is invalid.
	Todos []Todo `json:"todos"`
	// TimeoutMS overrides the processing timeout of this analysis (0 = default).
	TimeoutMS int64 `json:"timeout_ms"`
}

type taskResponse struct {
	ID        int         `json:"id"`
	Status    string      `json:"status"`
	Items     int         `json:"items"`
	TimeoutMS int64       `json:"timeout_ms"`
	Result    *Statistics `json:"result,omitempty"`
	Error     string      `json:"error,omitempty"`
}

func toResponse(a AnalysisTask) taskResponse {
	return taskResponse{
		ID:        a.ID,
		Status:    a.Status,
		Items:     len(a.Input),
		TimeoutMS: a.Timeout.Milliseconds(),
		Result:    a.Result,
		Error:     a.Error,
	}
}

type errorResponse struct {
	Error string `json:"error"`
}

// ---------- handlers: analyses ----------

// createTask: validate → create + enqueue (one atomic step) → 202 at once.
func (s *Server) createTask(w http.ResponseWriter, r *http.Request) {
	if s.shuttingDown() {
		writeError(w, http.StatusServiceUnavailable, "server is shutting down, new tasks are not accepted")
		return
	}
	var req createTaskRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Todos != nil && len(req.Todos) == 0 {
		writeError(w, http.StatusBadRequest, "todos must not be an empty array")
		return
	}
	if req.TimeoutMS < 0 {
		writeError(w, http.StatusBadRequest, "timeout_ms must not be negative")
		return
	}
	// The request context is deliberately NOT passed on: the analysis must
	// keep running after this handler returns (it runs under the pool context).
	task, err := s.m.SubmitNewAnalysis(req.Todos, time.Duration(req.TimeoutMS)*time.Millisecond)
	switch {
	case err == nil:
		w.Header().Set("Location", fmt.Sprintf("/tasks/%d", task.ID))
		writeJSON(w, http.StatusAccepted, toResponse(task))
	case errors.Is(err, ErrInvalidInput):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "task queue is full, try again later")
	case errors.Is(err, ErrPoolStopped), errors.Is(err, ErrPoolNotStarted):
		writeError(w, http.StatusServiceUnavailable, "server is shutting down, new tasks are not accepted")
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

// getTask returns the current state. With ?wait=<duration> (e.g. 2s, max 30s)
// it long-polls: it waits until the analysis is final, the wait times out,
// the client disconnects or shutdown begins, and then returns the current
// state. Waiting never affects the analysis itself.
func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	if raw := r.URL.Query().Get("wait"); raw != "" {
		wait, err := time.ParseDuration(raw)
		if err != nil || wait <= 0 || wait > maxWait {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("wait must be a duration in (0, %s], e.g. 2s", maxWait))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), wait)
		defer cancel()
		stopWaiting := context.AfterFunc(s.stopCtx, cancel) // shutdown also ends the wait
		defer stopWaiting()

		_, err = s.m.WaitAnalysisContext(ctx, id)
		switch {
		case errors.Is(err, ErrNotFound):
			writeError(w, http.StatusNotFound, err.Error())
			return
		case r.Context().Err() != nil:
			return // client is gone: nobody to answer
		}
		// nil, deadline, shutdown, or ErrInvalidState (Pending): return current state below
	}
	task, err := s.m.GetAnalysis(id)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, toResponse(task))
}

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	all := s.m.ListAnalyses()
	out := make([]taskResponse, 0, len(all))
	for _, a := range all {
		out = append(out, toResponse(a))
	}
	writeJSON(w, http.StatusOK, out)
}

// cancelTask: 200 if canceled at once (it was still waiting), 202 if the
// cancellation was sent to a running analysis, 409 if already final.
func (s *Server) cancelTask(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	_, err := s.m.CancelAnalysis(id)
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
		return
	case errors.Is(err, ErrInvalidState):
		writeError(w, http.StatusConflict, err.Error())
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	task, err := s.m.GetAnalysis(id)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	code := http.StatusOK
	if !isFinal(task.Status) {
		code = http.StatusAccepted // the worker will mark it Canceled shortly
	}
	writeJSON(w, code, toResponse(task))
}

// ---------- handlers: saved to-do list (Checkpoint 1 domain) ----------

type createTodoRequest struct {
	Name      string `json:"name"`
	Completed bool   `json:"completed"`
}

func (s *Server) createTodo(w http.ResponseWriter, r *http.Request) {
	var req createTodoRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	todo, err := s.m.AddTask(req.Name)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Completed {
		if err := s.m.CompleteTask(todo.ID); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		todo.IsCompleted = true
	}
	writeJSON(w, http.StatusCreated, todo)
}

func (s *Server) listTodos(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.m.ListTasks())
}

func (s *Server) completeTodo(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	if _, err := s.m.GetTask(id); err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err := s.m.CompleteTask(id); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	todo, _ := s.m.GetTask(id)
	writeJSON(w, http.StatusOK, todo)
}

// ---------- helpers ----------

func pathID(w http.ResponseWriter, r *http.Request) (int, bool) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "id must be a positive integer")
		return 0, false
	}
	return id, true
}

// decodeJSON reads exactly one JSON object with known fields. On error it
// writes 400 (or 413 for a too large body) and returns false.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var tooBig *http.MaxBytesError
		switch {
		case errors.As(err, &tooBig):
			writeError(w, http.StatusRequestEntityTooLarge, "request body is too large")
		case errors.Is(err, io.EOF):
			writeError(w, http.StatusBadRequest, "request body is empty")
		default:
			writeError(w, http.StatusBadRequest, "malformed JSON: "+err.Error())
		}
		return false
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "request body must contain a single JSON object")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v) // the client may be gone; nothing useful to do
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, errorResponse{Error: msg})
}

// ---------- server lifecycle ----------

// runServer serves the API on ln until ctx is canceled (Ctrl+C / SIGTERM in
// main), then shuts down gracefully within shutdownTimeout:
//
//  1. BeginShutdown + StopAccepting: POST /tasks returns 503, the queue
//     rejects submissions, long-polls return.
//  2. http.Server.Shutdown: stop listening, wait for in-flight requests.
//  3. TaskManager.ShutdownContext: close the queue, let workers finish every
//     accepted analysis, wait for them to exit.
//
// Steps 2 and 3 share one deadline. If it expires, open connections are
// closed, unfinished analyses are canceled and an error is returned.
// The worker pool of m must already be started.
func runServer(ctx context.Context, ln net.Listener, m *TaskManager, shutdownTimeout time.Duration, logf func(string, ...any)) error {
	api := NewServer(m)
	srv := &http.Server{
		Handler:           api,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      maxWait + 10*time.Second, // long-poll GET may wait up to maxWait
		IdleTimeout:       60 * time.Second,
	}

	serveErr := make(chan error, 1) // buffered: the goroutine never blocks, so it cannot leak
	go func() { serveErr <- srv.Serve(ln) }()
	logf("listening on http://%s", ln.Addr())

	select {
	case <-ctx.Done():
	case err := <-serveErr: // listener failed: still stop the workers
		api.BeginShutdown()
		shCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		return errors.Join(fmt.Errorf("http server: %w", err), m.ShutdownContext(shCtx))
	}

	// The shutdown deadline starts from a fresh context: ctx is already canceled.
	shCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	api.BeginShutdown()
	m.StopAccepting()
	logf("shutdown started (%v): new tasks are rejected, deadline %s", context.Cause(ctx), shutdownTimeout)
	var errs []error
	if err := srv.Shutdown(shCtx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
		_ = srv.Close() // deadline expired: drop remaining connections
	}
	<-serveErr // Serve has returned (http.ErrServerClosed)
	logf("http server stopped, waiting for accepted tasks")

	if err := m.ShutdownContext(shCtx); err != nil {
		errs = append(errs, fmt.Errorf("worker pool: %w", err))
	} else {
		logf("all accepted tasks finished, workers stopped")
	}
	return errors.Join(errs...)
}
