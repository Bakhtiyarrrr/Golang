package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// Checkpoint 3: HTTP API tests (requirements 1–8 and 12 of the specification).

// 4 to-dos, 2 completed → total 4, completed 2, not completed 2, 50%.
const validTaskBody = `{"todos":[
	{"name":"Study Go","completed":true},
	{"name":"Write tests"},
	{"name":"Read docs","completed":true},
	{"name":"Gym"}]}`

// newAPI starts a worker pool and an httptest server for the API.
// Cleanup order (reverse): close HTTP server → release processor → Shutdown.
func newAPI(t *testing.T, p Processor, workers, capacity int) (*TaskManager, *Server, *httptest.Server) {
	t.Helper()
	m := newPool(t, p, workers, capacity)
	api := NewServer(m)
	ts := httptest.NewServer(api)
	t.Cleanup(ts.Close)
	return m, api, ts
}

func do(t *testing.T, method, url, body string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, data
}

func decodeTask(t *testing.T, data []byte) taskResponse {
	t.Helper()
	var tr taskResponse
	if err := json.Unmarshal(data, &tr); err != nil {
		t.Fatalf("bad task JSON %q: %v", data, err)
	}
	return tr
}

func decodeError(t *testing.T, data []byte) string {
	t.Helper()
	var er errorResponse
	if err := json.Unmarshal(data, &er); err != nil || er.Error == "" {
		t.Fatalf("expected JSON error body, got %q (%v)", data, err)
	}
	return er.Error
}

// postTask creates a task and requires 202.
func postTask(t *testing.T, ts *httptest.Server, body string) taskResponse {
	t.Helper()
	code, _, data := do(t, http.MethodPost, ts.URL+"/tasks", body)
	if code != http.StatusAccepted {
		t.Fatalf("POST /tasks = %d %s, want 202", code, data)
	}
	return decodeTask(t, data)
}

// getTask returns the task; wait != "" uses long polling (?wait=...).
func getTask(t *testing.T, ts *httptest.Server, id int, wait string) taskResponse {
	t.Helper()
	url := fmt.Sprintf("%s/tasks/%d", ts.URL, id)
	if wait != "" {
		url += "?wait=" + wait
	}
	code, _, data := do(t, http.MethodGet, url, "")
	if code != http.StatusOK {
		t.Fatalf("GET %s = %d %s", url, code, data)
	}
	return decodeTask(t, data)
}

// ---------- 1. successful creation ----------

func TestHTTPCreateTask(t *testing.T) {
	_, _, ts := newAPI(t, ProgressProcessor{}, 2, 10)

	code, hdr, data := do(t, http.MethodPost, ts.URL+"/tasks", validTaskBody)
	if code != http.StatusAccepted {
		t.Fatalf("status = %d %s, want 202", code, data)
	}
	if ct := hdr.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	tr := decodeTask(t, data)
	// The response is built at submission time, before any worker can claim it.
	if tr.ID != 1 || tr.Status != Queued || tr.Items != 4 || tr.Result != nil {
		t.Fatalf("unexpected response %+v", tr)
	}
	if tr.TimeoutMS != DefaultProcessTimeout.Milliseconds() {
		t.Fatalf("timeout_ms = %d", tr.TimeoutMS)
	}
	if loc := hdr.Get("Location"); loc != "/tasks/1" {
		t.Fatalf("Location = %q", loc)
	}
	if second := postTask(t, ts, validTaskBody); second.ID != 2 {
		t.Fatalf("second ID = %d, want 2 (unique IDs)", second.ID)
	}
}

func TestHTTPCreateTaskFromSavedTodos(t *testing.T) {
	_, _, ts := newAPI(t, ProgressProcessor{}, 2, 10)
	for _, body := range []string{`{"name":"A","completed":true}`, `{"name":"B"}`, `{"name":"C"}`} {
		if code, _, data := do(t, http.MethodPost, ts.URL+"/todos", body); code != http.StatusCreated {
			t.Fatalf("POST /todos = %d %s", code, data)
		}
	}
	if code, _, data := do(t, http.MethodPost, ts.URL+"/todos/2/complete", ""); code != http.StatusOK {
		t.Fatalf("complete = %d %s", code, data)
	}
	if code, _, _ := do(t, http.MethodPost, ts.URL+"/todos/2/complete", ""); code != http.StatusConflict {
		t.Fatalf("completing twice = %d, want 409", code)
	}
	tr := postTask(t, ts, `{}`) // no "todos" field → snapshot of the saved list
	got := getTask(t, ts, tr.ID, "5s")
	if got.Status != Completed || got.Result == nil || got.Result.Total != 3 || got.Result.Completed != 2 {
		t.Fatalf("unexpected result %+v", got)
	}
}

// ---------- 2. invalid input and malformed JSON ----------

func TestHTTPCreateTaskInvalidInput(t *testing.T) {
	m, _, ts := newAPI(t, ProgressProcessor{}, 2, 10)
	cases := []struct {
		name, body string
		code       int
		errPart    string
	}{
		{"malformed JSON", `{"todos": [`, 400, "malformed JSON"},
		{"empty body", ``, 400, "empty"},
		{"not an object", `[1, 2]`, 400, "malformed JSON"},
		{"wrong field type", `{"todos": "abc"}`, 400, "malformed JSON"},
		{"unknown field", `{"todo": [{"name": "x"}]}`, 400, "unknown field"},
		{"two objects", `{"todos":[{"name":"a"}]} {}`, 400, "single JSON object"},
		{"empty array", `{"todos": []}`, 400, "empty"},
		{"blank name", `{"todos": [{"name": "  "}]}`, 400, "empty name"},
		{"negative timeout", `{"todos":[{"name":"a"}],"timeout_ms":-1}`, 400, "negative"},
		{"huge timeout", `{"todos":[{"name":"a"}],"timeout_ms":99999999}`, 400, "timeout"},
		{"saved list is empty", `{}`, 400, "empty"},
		{"body too large", `{"todos":[{"name":"` + strings.Repeat("x", maxBodyBytes) + `"}]}`, 413, "too large"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, hdr, data := do(t, http.MethodPost, ts.URL+"/tasks", tc.body)
			if code != tc.code {
				t.Fatalf("status = %d %s, want %d", code, data, tc.code)
			}
			if ct := hdr.Get("Content-Type"); ct != "application/json" {
				t.Fatalf("Content-Type = %q", ct)
			}
			if msg := decodeError(t, data); !strings.Contains(msg, tc.errPart) {
				t.Fatalf("error %q does not mention %q", msg, tc.errPart)
			}
		})
	}
	if n := len(m.ListAnalyses()); n != 0 {
		t.Fatalf("invalid requests created %d tasks", n)
	}
	if code, _, _ := do(t, http.MethodPut, ts.URL+"/tasks", validTaskBody); code != http.StatusMethodNotAllowed {
		t.Fatalf("PUT /tasks = %d, want 405", code)
	}
	if code, _, data := do(t, http.MethodPost, ts.URL+"/todos", `{"name":""}`); code != http.StatusBadRequest {
		t.Fatalf("POST /todos with empty name = %d %s", code, data)
	}
}

// ---------- 3. retrieval of an existing task, 5. status codes and data ----------

func TestHTTPGetTask(t *testing.T) {
	_, _, ts := newAPI(t, ProgressProcessor{}, 2, 10)
	created := postTask(t, ts, validTaskBody)

	got := getTask(t, ts, created.ID, "5s") // long poll until final
	want := Statistics{Total: 4, Completed: 2, NotCompleted: 2, CompletionRate: 50}
	if got.ID != created.ID || got.Status != Completed || got.Error != "" || got.Result == nil || *got.Result != want {
		t.Fatalf("got %+v, want Completed with %+v", got, want)
	}
	// Without ?wait the same final state is returned immediately.
	if again := getTask(t, ts, created.ID, ""); again.Status != Completed || *again.Result != want {
		t.Fatalf("plain GET: %+v", again)
	}
	code, _, data := do(t, http.MethodGet, ts.URL+"/tasks", "")
	var list []taskResponse
	if code != http.StatusOK || json.Unmarshal(data, &list) != nil || len(list) != 1 || list[0].ID != created.ID {
		t.Fatalf("GET /tasks = %d %s", code, data)
	}
}

// ---------- 4. nonexistent task ----------

func TestHTTPGetMissingTask(t *testing.T) {
	_, _, ts := newAPI(t, ProgressProcessor{}, 2, 10)
	cases := []struct {
		method, path string
		code         int
	}{
		{"GET", "/tasks/999", 404},
		{"GET", "/tasks/999?wait=1s", 404},
		{"POST", "/tasks/999/cancel", 404},
		{"GET", "/tasks/abc", 400},
		{"GET", "/tasks/0", 400},
		{"GET", "/tasks/-5", 400},
		{"GET", "/nope", 404},
	}
	for _, tc := range cases {
		code, _, data := do(t, tc.method, ts.URL+tc.path, "")
		if code != tc.code {
			t.Errorf("%s %s = %d %s, want %d", tc.method, tc.path, code, data, tc.code)
		}
	}
	created := postTask(t, ts, validTaskBody)
	for _, bad := range []string{"abc", "-1s", "0s", "1h"} {
		url := fmt.Sprintf("%s/tasks/%d?wait=%s", ts.URL, created.ID, bad)
		if code, _, _ := do(t, http.MethodGet, url, ""); code != http.StatusBadRequest {
			t.Errorf("wait=%s → %d, want 400", bad, code)
		}
	}
}

// ---------- 6. HTTP integration with asynchronous processing ----------

func TestHTTPProcessingIsAsynchronous(t *testing.T) {
	bp := newBlockingProcessor()
	_, _, ts := newAPI(t, bp, 2, 10)

	// The processor blocks until released. If the handler processed the task
	// itself, this POST would never return.
	created := postTask(t, ts, validTaskBody)
	waitStarted(t, bp, 1) // a worker (not the handler) is running it now

	if got := getTask(t, ts, created.ID, ""); got.Status != Processing || got.Result != nil {
		t.Fatalf("while processing: %+v", got)
	}
	// A short long-poll times out and returns the current state; it does not
	// affect the task.
	if got := getTask(t, ts, created.ID, "30ms"); got.Status != Processing {
		t.Fatalf("after wait timeout: %+v", got)
	}

	bp.releaseAll()
	got := getTask(t, ts, created.ID, "5s")
	if got.Status != Completed || got.Result == nil || got.Result.Total != 4 {
		t.Fatalf("after release: %+v", got)
	}
}

// The HTTP request context must not cancel an accepted task.
func TestHTTPRequestContextDoesNotCancelTask(t *testing.T) {
	bp := newBlockingProcessor()
	m, _, ts := newAPI(t, bp, 2, 10)

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/tasks", strings.NewReader(validTaskBody))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	created := decodeTask(t, mustRead(t, resp))
	waitStarted(t, bp, 1)

	// A client that waits with ?wait and then disconnects.
	waitReq, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("%s/tasks/%d?wait=30s", ts.URL, created.ID), nil)
	waitErr := make(chan error, 1)
	go func() {
		r, err := http.DefaultClient.Do(waitReq)
		if err == nil {
			r.Body.Close()
		}
		waitErr <- err
	}()

	cancel() // both request contexts are canceled now
	select {
	case err := <-waitErr:
		if err == nil {
			t.Fatal("expected the canceled long-poll request to fail on the client")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled long-poll did not return")
	}
	if s := status(t, m, created.ID); s != Processing {
		t.Fatalf("task status after request cancellation = %s, want Processing", s)
	}
	bp.releaseAll()
	if a := waitDone(t, m, created.ID); a.Status != Completed {
		t.Fatalf("task = %s, want Completed", a.Status)
	}
}

func mustRead(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d %s", resp.StatusCode, data)
	}
	return data
}

// ---------- 7. concurrent HTTP requests ----------

func TestHTTPConcurrentRequests(t *testing.T) {
	m, _, ts := newAPI(t, ProgressProcessor{}, 4, 200)
	const n = 100

	type created struct{ id, total int }
	results := make(chan created, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(2)
		go func() { // writer: task i has i+1 to-dos, i of them completed
			defer wg.Done()
			todos := make([]Todo, i+1)
			for k := range todos {
				todos[k] = Todo{Name: fmt.Sprintf("todo %d", k), IsCompleted: k < i}
			}
			body, _ := json.Marshal(createTaskRequest{Todos: todos})
			code, _, data := do(t, http.MethodPost, ts.URL+"/tasks", string(body))
			if code != http.StatusAccepted {
				t.Errorf("POST = %d %s", code, data)
				return
			}
			results <- created{decodeTask(t, data).ID, i + 1}
		}()
		go func() { // reader running at the same time
			defer wg.Done()
			if code, _, _ := do(t, http.MethodGet, ts.URL+"/tasks", ""); code != http.StatusOK {
				t.Errorf("GET /tasks = %d", code)
			}
		}()
	}
	wg.Wait()
	close(results)

	seen := map[int]bool{}
	for c := range results {
		if seen[c.id] {
			t.Fatalf("duplicate task ID %d", c.id)
		}
		seen[c.id] = true
		a := waitDone(t, m, c.id)
		// each result belongs to its own task
		if a.Status != Completed || a.Result.Total != c.total || a.Result.Completed != c.total-1 {
			t.Fatalf("task %d: %s %+v, want total %d", c.id, a.Status, a.Result, c.total)
		}
	}
	if len(seen) != n {
		t.Fatalf("created %d tasks, want %d", len(seen), n)
	}
}

// ---------- 8. full queue ----------

func TestHTTPFullQueue(t *testing.T) {
	bp := newBlockingProcessor()
	m, _, ts := newAPI(t, bp, 2, 2)

	first := []taskResponse{postTask(t, ts, validTaskBody), postTask(t, ts, validTaskBody)}
	waitStarted(t, bp, 2)                                                                 // both workers busy
	first = append(first, postTask(t, ts, validTaskBody), postTask(t, ts, validTaskBody)) // queue: 2/2

	code, hdr, data := do(t, http.MethodPost, ts.URL+"/tasks", validTaskBody)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("POST with full queue = %d %s, want 503", code, data)
	}
	if hdr.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q", hdr.Get("Retry-After"))
	}
	if msg := decodeError(t, data); !strings.Contains(msg, "queue is full") {
		t.Fatalf("error = %q", msg)
	}
	if n := len(m.ListAnalyses()); n != 4 { // the rejected request stored nothing
		t.Fatalf("stored tasks = %d, want 4", n)
	}

	bp.releaseAll()
	for _, tr := range first {
		if a := waitDone(t, m, tr.ID); a.Status != Completed {
			t.Fatalf("task %d = %s", tr.ID, a.Status)
		}
	}
	postTask(t, ts, validTaskBody) // there is room again
}

// ---------- 12. rejection after shutdown begins (API level) ----------

func TestHTTPRejectsSubmissionsAfterShutdownBegins(t *testing.T) {
	bp := newBlockingProcessor()
	m, api, ts := newAPI(t, bp, 2, 10)
	created := postTask(t, ts, validTaskBody)
	waitStarted(t, bp, 1)

	// A client is long-polling a running task when shutdown begins: it must be
	// answered at once instead of blocking http.Server.Shutdown.
	pollDone := make(chan taskResponse, 1)
	go func() {
		code, _, data := do(t, http.MethodGet, fmt.Sprintf("%s/tasks/%d?wait=30s", ts.URL, created.ID), "")
		if code != http.StatusOK {
			t.Errorf("long-poll = %d", code)
		}
		var tr taskResponse
		_ = json.Unmarshal(data, &tr)
		pollDone <- tr
	}()

	api.BeginShutdown()
	select {
	case tr := <-pollDone:
		if tr.Status != Processing {
			t.Fatalf("long-poll returned %+v", tr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("long-poll was not released by shutdown")
	}

	code, _, data := do(t, http.MethodPost, ts.URL+"/tasks", validTaskBody)
	if code != http.StatusServiceUnavailable || !strings.Contains(decodeError(t, data), "shutting down") {
		t.Fatalf("POST after shutdown began = %d %s, want 503", code, data)
	}
	if code, _, _ := do(t, http.MethodGet, ts.URL+"/health", ""); code != http.StatusServiceUnavailable {
		t.Fatalf("/health = %d, want 503", code)
	}
	// Reading existing tasks still works, and the accepted task is not affected.
	if got := getTask(t, ts, created.ID, ""); got.Status != Processing {
		t.Fatalf("existing task: %+v", got)
	}
	if n := len(m.ListAnalyses()); n != 1 {
		t.Fatalf("stored tasks = %d, want 1", n)
	}
	bp.releaseAll()
	if a := waitDone(t, m, created.ID); a.Status != Completed {
		t.Fatalf("accepted task = %s, want Completed", a.Status)
	}
}
