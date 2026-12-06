# SIS Checkpoint 3 — Smart To-Do List Progress Analyzer (HTTP API)

An in-memory Go application that calculates progress statistics for to-do lists. `Todo` is a to-do item. `AnalysisTask` is the SIS unit of work. It has its own ID, an input snapshot of a to-do list, a status and a calculated result.

| Checkpoint | What it added |
|---|---|
| 1 | synchronous, in-memory domain logic: to-dos, analyses, validation, unit tests |
| 2 | bounded queue + fixed worker pool, `sync.RWMutex`, concurrency tests |
| **3** | **HTTP API (`net/http`), context cancellation and timeouts, graceful shutdown, integration tests** |

All Checkpoint 1 and 2 behaviour is kept. The console menu still works (`go run .`).

## Build and run

Requires Go 1.22+ (the API uses method and path patterns of `http.ServeMux`, for example `GET /tasks/{id}`).

```bash
go build -o sis .            # build (sis.exe on Windows)

go run . serve               # HTTP API on :8080
go run .                     # console menu (Checkpoints 1–2)
```

Flags of `serve`:

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `:8080` | listen address |
| `-workers` | `3` | number of worker goroutines (≥ 2) |
| `-queue` | `10` | capacity of the bounded task queue |
| `-task-timeout` | `5s` | default processing timeout per task |
| `-shutdown-timeout` | `10s` | maximum time for graceful shutdown |
| `-step-delay` | `0` | simulated work per to-do item. Makes processing slow enough to try timeouts, cancellation and shutdown by hand |

Example for a demo: `go run . serve -step-delay 300ms -task-timeout 3s`. Stop the server with **Ctrl+C**.

## HTTP API

All bodies are JSON. Errors always look like `{"error": "message"}`.

| Method and path | Purpose | Success | Errors |
|---|---|---|---|
| `POST /tasks` | create an analysis and put it into the worker queue | `202` | `400` invalid input / malformed JSON, `413` body > 1 MiB, `503` queue full or shutting down |
| `GET /tasks/{id}` | current state and result | `200` | `400` bad id or `wait`, `404` not found |
| `GET /tasks/{id}?wait=2s` | long poll: waits up to `wait` (max 30s) until the task is final, then returns the current state | `200` | same as above |
| `GET /tasks` | all analyses | `200` | |
| `POST /tasks/{id}/cancel` | cancel an analysis | `200` canceled at once, `202` cancellation sent to a running task | `404`, `409` already final |
| `POST /todos` | add a to-do to the saved list | `201` | `400` |
| `GET /todos` | saved to-do list | `200` | |
| `POST /todos/{id}/complete` | mark a saved to-do completed | `200` | `404`, `409` already completed |
| `GET /health` | liveness | `200` | `503` while shutting down |

### Create a task

```bash
curl -i -X POST localhost:8080/tasks \
  -d '{"todos":[{"name":"Study Go","completed":true},{"name":"Write tests"}],"timeout_ms":3000}'
```

```http
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/1

{"id":1,"status":"Queued","items":2,"timeout_ms":3000}
```

- `todos` is the analysis input. It must be a non-empty array, and every `name` must be non-empty after trimming. At most 10000 items.
- If `todos` is **omitted** (`{}`), the analysis uses a snapshot of the saved list from `POST /todos`. This is the Checkpoint 1 behaviour.
- `timeout_ms` is optional. `0` or omitted means the server default. The maximum is 60000.
- Unknown fields, wrong types, an empty body or several JSON values return `400`.

The response comes back **immediately**. The task is processed later by a worker.

### Get a task

```bash
curl localhost:8080/tasks/1
# {"id":1,"status":"Processing","items":2,"timeout_ms":3000}

curl "localhost:8080/tasks/1?wait=5s"
# {"id":1,"status":"Completed","items":2,"timeout_ms":3000,
#  "result":{"total":2,"completed":1,"not_completed":1,"completion_rate":50}}
```

Other final states:

```json
{"id":2,"status":"TimedOut","items":4,"timeout_ms":500,"error":"processing timed out after 500ms"}
{"id":3,"status":"Canceled","items":4,"timeout_ms":3000,"error":"canceled during processing: canceled by user"}
{"id":4,"status":"Failed","items":1,"timeout_ms":5000,"error":"..."}
```

### Errors

```bash
curl -i -X POST localhost:8080/tasks -d '{"todos": ['
# HTTP/1.1 400 Bad Request   {"error":"malformed JSON: unexpected EOF"}

curl -i localhost:8080/tasks/42
# HTTP/1.1 404 Not Found     {"error":"analysis with ID 42 not found"}

# queue full
# HTTP/1.1 503 Service Unavailable   Retry-After: 1   {"error":"task queue is full, try again later"}
```

> **Windows PowerShell:** use `curl.exe` (not the `curl` alias), or
> `Invoke-RestMethod -Method Post -Uri http://localhost:8080/tasks -ContentType 'application/json' -Body '{"todos":[{"name":"A"}]}'`.

## Project structure

| File | Contents |
|---|---|
| `todo.go` | `Todo`, `TaskManager`, to-do operations |
| `analysis.go` | `AnalysisTask`, lifecycle states, `Processor`, create / submit / process / cancel / wait |
| `worker.go` | bounded queue, worker pool, pool context, `Shutdown` / `ShutdownContext` |
| `server.go` | HTTP handlers, JSON handling, `runServer` (server lifecycle and graceful shutdown) |
| `main.go` | `serve` command (flags, signals) and the console menu |
| `cli.go` | console menu |
| `main_test.go` | Checkpoint 1 tests |
| `concurrency_test.go` | Checkpoint 2 tests |
| `http_test.go` | Checkpoint 3: HTTP API tests |
| `lifecycle_test.go` | Checkpoint 3: cancellation, timeouts, graceful shutdown |

## How the HTTP API uses the worker pool

```text
 HTTP client                 handler (server.go)                  worker pool (worker.go)
 ───────────                 ───────────────────                  ───────────────────────
 POST /tasks ──► decode + validate JSON
                 SubmitNewAnalysis ── one m.mu critical section ──┐
                   • check input                                  │
                   • trySubmit(id) into jobs (non-blocking) ──────┼─► [ jobs chan int, cap N ] ─► worker 1..K
                   • store task as Queued                         │                               │ claim: Queued → Processing
 ◄── 202 {id, "Queued"}  (returns at once, no processing) ◄───────┘                               │ Process(ctx, snapshot) (no lock)
                                                                                                  │ finish: Completed / Failed /
 GET /tasks/{id} ──► GetAnalysis (RLock, copy) ◄──────────── TaskManager maps (sync.RWMutex) ◄────┘         TimedOut / Canceled
```

- Handlers **never** call the processor. `POST /tasks` only validates the input and enqueues the work. Processing always happens in the existing worker pool from Checkpoint 2.
- **Creation and enqueueing are atomic.** `SubmitNewAnalysis` reserves the ID, sends it to the queue with a non-blocking `select` and stores the task, all under `TaskManager.mu`. If the queue is full (`ErrQueueFull` → `503` + `Retry-After`) or the pool is stopped (`ErrPoolStopped` → `503`), **nothing is stored**, so rejected requests leave no garbage tasks.
- A worker can receive the ID before the handler unlocks. It needs `m.mu` to claim the task, so it always sees the stored `Queued` task.
- `net/http` runs each request in its own goroutine. Concurrency safety comes from the Checkpoint 2 design: one `RWMutex` protects all shared data, getters return deep copies, and every check-and-change step runs in one critical section.
- The Checkpoint 2 API (`CreateAnalysis` → `SubmitAnalysis`) is unchanged and is still used by the console menu.

## Analysis lifecycle

```text
Pending ──SubmitAnalysis──► Queued ──worker──► Processing ──► Completed
   │                          │                    ├────────► Failed     (processor error)
   │                          │                    ├────────► TimedOut   (processing deadline expired)
   │                          │                    └────────► Canceled   (cancel request / forced shutdown)
   └──────────────────────────┴──── cancel / forced shutdown ──► Canceled
```

`Completed`, `Failed`, `TimedOut` and `Canceled` are final. Only `Completed` has a result. Each task has a `done` channel that is closed exactly once, by whoever moves it into a final state. That can be the worker, `CancelAnalysis` for a waiting task, or `claim` during a forced shutdown.

## Cancellation and timeouts

Every analysis runs with its own context, created by the worker in `claim`:

```text
pool context  (context.Background, canceled only by a forced shutdown)
  └─ WithCancelCause   → POST /tasks/{id}/cancel cancels this one task (cause: "canceled by user")
       └─ WithTimeout  → processing deadline (timeout_ms or -task-timeout)
```

- **The HTTP request context is not used for processing.** The task context comes from the pool. A finished request or a disconnected client never cancels an accepted task. This is tested in `TestHTTPRequestContextDoesNotCancelTask`.
- **`Processor.Process(ctx, input)`** checks `ctx` before each item and while it waits in `StepDelay` (`select` on `ctx.Done()`). It returns `ctx.Err()` promptly, so a canceled task frees its worker. No goroutine is left behind.
- **Timeout:** if the deadline expires, the task becomes `TimedOut` with an error message and **no result**.
- **Cancel:**
  - a `Pending` or `Queued` task becomes `Canceled` immediately (`200`). Its ID stays in the channel, but the worker's `claim` sees `Canceled` and skips it, so it is never processed.
  - for a `Processing` task the cancel function is called (`202`). The worker then stores `Canceled`.
  - a task that is already final returns `409`.
- **A late result is not trusted.** `finish` checks `ctx.Err()` **before** it looks at the processor's result. If the context was canceled or timed out, the task is never marked `Completed`, even if the processor still returned data. `context.Cause` tells timeout (`DeadlineExceeded` → `TimedOut`) apart from cancellation (`Canceled`).
- **Long polling** (`GET /tasks/{id}?wait=…`) uses `context.WithTimeout(r.Context(), wait)`. The wait ends when the timeout expires, when the client disconnects, or when shutdown begins (`context.AfterFunc`). Cancelling a **wait** never affects the task itself (`WaitAnalysisContext`).
- Resources are freed: `release()` stops the timer and the contexts after every analysis, and `cancel` is removed from the task in `finish`.

## Graceful shutdown

`serve` uses `signal.NotifyContext` (Ctrl+C / SIGTERM). When that context is canceled, `runServer` runs the following steps under **one deadline** (`-shutdown-timeout`):

1. **Stop accepting tasks:** `Server.BeginShutdown()` makes `POST /tasks` return `503` and ends open long polls. `TaskManager.StopAccepting()` closes the queue: every later submission fails with `ErrPoolStopped`.
2. **Stop the HTTP server:** `http.Server.Shutdown(ctx)` stops listening and waits for in-flight requests. If the deadline expires, `Close()` drops the remaining connections.
3. **Finish accepted tasks:** `TaskManager.ShutdownContext(ctx)`. Workers keep reading the closed channel until it is **empty** (`for id := range jobs`), so every accepted task is processed. The call then waits until all workers have exited (`WaitGroup` → `done` channel).
4. **Deadline expired:** the pool context is canceled with cause `ErrShutdownTimeout`. Running tasks stop and become `Canceled`, and queued tasks become `Canceled` without being processed. The function waits at most 2 more seconds for the workers and returns an error that wraps `ErrShutdownTimeout`. `serve` prints it and exits with code 1. Completion of all tasks is not guaranteed in this case, but no task is falsely marked `Completed`.

Why it is safe:

- **No send on a closed channel:** `trySubmit` checks `stopped` and sends under the same mutex that `stopAccepting` uses before it closes `jobs`. `jobs` is closed exactly once, by the pool.
- **No deadlock:** the lock order is always `TaskManager.mu → workerPool.mu`. Nobody waits for workers while holding `TaskManager.mu`, because workers need it to finish.
- **No leaked goroutines:** the `Serve` goroutine writes into a buffered channel, and `runServer` waits for it. Workers exit when the channel is drained. The helper goroutine that closes `done` exits after the workers.
- Calling `Shutdown` / `ShutdownContext` more than once, or concurrently, is safe.

Example log:

```text
[sis] listening on http://127.0.0.1:8080
[sis] shutdown started (context canceled): new tasks are rejected, deadline 10s
[sis] http server stopped, waiting for accepted tasks
[sis] all accepted tasks finished, workers stopped
```

## Tests

```bash
gofmt -l .             # must print nothing
go vet ./...
go test ./...
go test -race ./...    # on Windows the race detector needs cgo and gcc (e.g. MSYS2/MinGW)
go test -race -count=20 ./...   # repeat to check that the tests are stable
```

Checkpoint 1 and 2 tests are kept (`main_test.go`, `concurrency_test.go`). The only change is that the test processors now take a `context.Context`. Checkpoint 3 tests:

| # | Requirement | Test |
|---|---|---|
| 1 | successful creation through HTTP | `TestHTTPCreateTask`, `TestHTTPCreateTaskFromSavedTodos` |
| 2 | invalid input and malformed JSON | `TestHTTPCreateTaskInvalidInput` (12 cases, also checks that nothing is stored) |
| 3 | retrieval of an existing task | `TestHTTPGetTask` |
| 4 | nonexistent task | `TestHTTPGetMissingTask` |
| 5 | status codes and response data | checked in all HTTP tests (codes, `Content-Type`, `Location`, `Retry-After`, JSON fields) |
| 6 | HTTP + asynchronous processing | `TestHTTPProcessingIsAsynchronous`, `TestHTTPRequestContextDoesNotCancelTask` |
| 7 | concurrent HTTP requests | `TestHTTPConcurrentRequests` (100 POST + 100 GET in parallel, unique IDs, each result in its own task) |
| 8 | full queue | `TestHTTPFullQueue` |
| 9 | cancellation | `TestCancelRunningAndQueuedTasks`, `TestCancelPendingAnalysis`, `TestWaitAnalysisContextCancellation`, `TestProgressProcessorRespectsContext` |
| 10 | timeouts | `TestProcessingTimeoutViaHTTP`, `TestLateResultAfterTimeoutIsNotCompleted`, `TestSynchronousProcessingTimeout` |
| 11 | graceful shutdown, worker termination | `TestGracefulShutdownFinishesAcceptedTasks` (real TCP server + `runServer`), `TestShutdownTimeoutCancelsUnfinishedTasks`, `TestRunServerReportsShutdownTimeout` |
| 12 | rejection after shutdown begins | `TestHTTPRejectsSubmissionsAfterShutdownBegins`, `TestGracefulShutdownFinishesAcceptedTasks` |

The tests do **not** use `time.Sleep` for synchronization:

- `blockingProcessor` reports on a channel when processing starts. It then waits until the test releases it, or until its context is done.
- `TestGracefulShutdownFinishesAcceptedTasks` waits for a specific log line of `runServer` ("new tasks are rejected"). This tells the test exactly when shutdown has begun.
- `time.After` is used only as a safety timeout, so a bug makes a test fail instead of hang. Short real timeouts (20–100 ms) are used only where the timeout itself is the behaviour under test.
