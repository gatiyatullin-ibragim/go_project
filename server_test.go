package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// safety bounds a wait that should finish almost at once, so a bug fails the
// test instead of hanging it. It is never used to order events.
const safety = 5 * time.Second

// gate blocks workers inside processing until it is opened, and reports each
// task that reaches it. A blocked task also returns when its context ends.
type gate struct {
	started chan string
	release chan struct{}
	once    sync.Once
}

func newGate() *gate {
	return &gate{started: make(chan string, 128), release: make(chan struct{})}
}

func (g *gate) hook(ctx context.Context, id string) error {
	g.started <- id
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

func (g *gate) waitStarted(t *testing.T, n int) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for len(ids) < n {
		select {
		case id := <-g.started:
			ids = append(ids, id)
		case <-time.After(safety):
			t.Fatalf("only %d of %d tasks reached the workers", len(ids), n)
		}
	}
	return ids
}

type testAPI struct {
	repo    *MemoryTaskRepository
	proc    *Processor
	handler http.Handler
}

// newTestAPI starts a worker pool and its HTTP handler. g may be nil.
func newTestAPI(t *testing.T, cfg PoolConfig, g *gate) *testAPI {
	t.Helper()
	repo, proc := newTestEnv(t)
	if g != nil {
		proc.beforeAnalyze = g.hook
	}
	if err := proc.Start(cfg); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Cleanups run last-in first-out: open the gate, then stop the pool.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), safety)
		defer cancel()
		_ = proc.Shutdown(ctx)
	})
	if g != nil {
		t.Cleanup(g.open)
	}
	return &testAPI{repo: repo, proc: proc, handler: NewServer(proc, repo, nil).Handler()}
}

// drain shuts the pool down normally, which waits for every accepted task.
func (a *testAPI) drain(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), safety)
	defer cancel()
	if err := a.proc.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func (a *testAPI) do(t *testing.T, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req)
	return rec
}

func (a *testAPI) create(t *testing.T, logs ...string) taskResponse {
	t.Helper()
	rec := a.do(t, http.MethodPost, "/tasks", logsBody(logs...))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /tasks = %d %s, want 202", rec.Code, rec.Body)
	}
	return decodeTask(t, rec.Body)
}

func (a *testAPI) get(t *testing.T, id string) taskResponse {
	t.Helper()
	rec := a.do(t, http.MethodGet, "/tasks/"+id, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /tasks/%s = %d %s, want 200", id, rec.Code, rec.Body)
	}
	return decodeTask(t, rec.Body)
}

func logsBody(logs ...string) string {
	b, _ := json.Marshal(createTaskRequest{Logs: logs})
	return string(b)
}

func decodeTask(t *testing.T, r io.Reader) taskResponse {
	t.Helper()
	var resp taskResponse
	if err := json.NewDecoder(r).Decode(&resp); err != nil {
		t.Fatalf("decode task response: %v", err)
	}
	return resp
}

func decodeError(t *testing.T, r io.Reader) string {
	t.Helper()
	var resp errorResponse
	if err := json.NewDecoder(r).Decode(&resp); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if resp.Error == "" {
		t.Fatal("error response has an empty message")
	}
	return resp.Error
}

var defaultPool = PoolConfig{Workers: 2, QueueCapacity: 8}

func TestHTTPCreateTask(t *testing.T) {
	api := newTestAPI(t, defaultPool, nil)

	rec := api.do(t, http.MethodPost, "/tasks", logsBody(sampleLogs...))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (%s)", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	got := decodeTask(t, rec.Body)
	want := taskResponse{ID: "task-1", Status: "queued"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("body = %+v, want %+v", got, want)
	}
	if loc := rec.Header().Get("Location"); loc != "/tasks/task-1" {
		t.Errorf("Location = %q, want /tasks/task-1", loc)
	}

	second := api.create(t, sampleLogs...)
	if second.ID == got.ID {
		t.Errorf("two tasks got the same id %q", got.ID)
	}
}

func TestHTTPCreateTaskInvalidInput(t *testing.T) {
	tests := []struct {
		name        string
		body        string
		contentType string
		wantStatus  int
		wantErr     string
	}{
		{"malformed JSON", `{"logs": [`, "application/json", 400, "malformed JSON"},
		{"not an object", `["[INFO] 2026-10-15 x"]`, "application/json", 400, "malformed JSON"},
		{"wrong field type", `{"logs": "[INFO] 2026-10-15 x"}`, "application/json", 400, "malformed JSON"},
		{"unknown field", `{"lines": ["[INFO] 2026-10-15 x"]}`, "application/json", 400, "unknown field"},
		{"two JSON values", `{"logs": ["[INFO] 2026-10-15 x"]} {}`, "application/json", 400, "single JSON object"},
		{"empty body", ``, "application/json", 400, "empty"},
		{"missing logs", `{}`, "application/json", 400, "at least one line"},
		{"empty logs", `{"logs": []}`, "application/json", 400, "at least one line"},
		{"invalid log line", `{"logs": ["[INFO] 2026-10-15 ok", "garbage"]}`, "application/json", 400, "line 2: invalid log line"},
		{"unknown level", `{"logs": ["[DEBUG] 2026-10-15 x"]}`, "application/json", 400, "unknown level"},
		{"wrong content type", `{"logs": ["[INFO] 2026-10-15 x"]}`, "text/plain", 415, "application/json"},
		{"body too large", `{"logs": ["` + strings.Repeat("a", maxRequestBody) + `"]}`, "application/json", 413, "exceeds"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			api := newTestAPI(t, defaultPool, nil)
			req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			rec := httptest.NewRecorder()
			api.handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (%s)", rec.Code, tc.wantStatus, rec.Body)
			}
			if msg := decodeError(t, rec.Body); !strings.Contains(msg, tc.wantErr) {
				t.Errorf("error = %q, want it to mention %q", msg, tc.wantErr)
			}
			// A rejected request must not create a task.
			if rec := api.do(t, http.MethodGet, "/tasks/task-1", ""); rec.Code != http.StatusNotFound {
				t.Errorf("task created for an invalid request: %d %s", rec.Code, rec.Body)
			}
		})
	}
}

func TestHTTPGetCompletedTask(t *testing.T) {
	api := newTestAPI(t, defaultPool, nil)
	created := api.create(t, sampleLogs...)
	api.drain(t)

	got := api.get(t, created.ID)
	want := taskResponse{
		ID:     created.ID,
		Status: "completed",
		Result: &resultResponse{
			TotalLines: 5,
			Stats:      map[string]int{"INFO": 2, "WARN": 1, "ERROR": 2},
			Alerts: []alertResponse{
				{Line: 2, Level: "ERROR", Trigger: "timeout", Message: "DB connection timeout"},
				{Line: 4, Level: "ERROR", Trigger: "failed", Message: "Request failed after retry"},
				{Line: 5, Level: "INFO", Trigger: "panic", Message: "Worker PANIC recovered"},
			},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("GET = %+v\nwant  %+v", got, want)
	}
}

func TestHTTPGetNonexistentTask(t *testing.T) {
	api := newTestAPI(t, defaultPool, nil)
	rec := api.do(t, http.MethodGet, "/tasks/task-404", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	if msg := decodeError(t, rec.Body); !strings.Contains(msg, "task-404") {
		t.Errorf("error = %q, want it to name the task", msg)
	}
}

func TestHTTPMethodNotAllowed(t *testing.T) {
	api := newTestAPI(t, defaultPool, nil)
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/tasks"},
		{http.MethodDelete, "/tasks/task-1"},
	} {
		if rec := api.do(t, tc.method, tc.path, ""); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s = %d, want 405", tc.method, tc.path, rec.Code)
		}
	}
}

// The handler returns 202 while the worker is still busy with the task, and
// GET shows each state in turn: queued -> processing -> completed.
func TestHTTPProcessesTasksAsynchronously(t *testing.T) {
	g := newGate()
	api := newTestAPI(t, defaultPool, g)

	created := api.create(t, sampleLogs...)
	if created.Status != "queued" {
		t.Fatalf("status after POST = %q, want queued", created.Status)
	}

	g.waitStarted(t, 1)
	if got := api.get(t, created.ID); got.Status != "processing" || got.Result != nil {
		t.Fatalf("while blocked: %+v, want processing without a result", got)
	}

	g.open()
	api.drain(t)
	if got := api.get(t, created.ID); got.Status != "completed" || got.Result == nil {
		t.Fatalf("after processing: %+v, want completed with a result", got)
	}
}

// Canceling the HTTP request after it returned must not cancel the task.
func TestHTTPRequestContextDoesNotCancelTask(t *testing.T) {
	g := newGate()
	api := newTestAPI(t, defaultPool, g)

	reqCtx, cancelReq := context.WithCancel(context.Background())
	req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/tasks", strings.NewReader(logsBody(sampleLogs...)))
	rec := httptest.NewRecorder()
	api.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	id := decodeTask(t, rec.Body).ID

	g.waitStarted(t, 1)
	cancelReq() // the client has gone away while the task is processing
	g.open()
	api.drain(t)

	if got := api.get(t, id); got.Status != "completed" {
		t.Errorf("task = %+v, want completed despite the canceled request", got)
	}
}

func TestHTTPConcurrentRequests(t *testing.T) {
	const clients = 50
	repo, proc := newTestEnv(t)
	if err := proc.Start(PoolConfig{Workers: 4, QueueCapacity: clients}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proc.Stop() })
	srv := httptest.NewServer(NewServer(proc, repo, nil).Handler())
	defer srv.Close()

	ids := make([]string, clients)
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	for i := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			logs := []string{fmt.Sprintf("[ERROR] 2026-10-15 client %d timeout", i)}
			resp, err := http.Post(srv.URL+"/tasks", "application/json", strings.NewReader(logsBody(logs...)))
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusAccepted {
				errs <- fmt.Errorf("client %d: status %d", i, resp.StatusCode)
				return
			}
			var created taskResponse
			if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
				errs <- err
				return
			}
			ids[i] = created.ID

			// Concurrent reads while workers write.
			get, err := http.Get(srv.URL + "/tasks/" + created.ID)
			if err != nil {
				errs <- err
				return
			}
			get.Body.Close()
			if get.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("client %d: GET status %d", i, get.StatusCode)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if t.Failed() {
		return
	}

	if err := proc.Stop(); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool, clients)
	for i, id := range ids {
		if seen[id] {
			t.Errorf("duplicate task id %q", id)
		}
		seen[id] = true
		task, err := repo.GetByID(id)
		if err != nil {
			t.Fatalf("client %d: %v", i, err)
		}
		// Each task must hold its own client's line, not another's.
		want := fmt.Sprintf("client %d timeout", i)
		if task.State != StateCompleted || len(task.Result.Alerts) != 1 || task.Result.Alerts[0].Message != want {
			t.Errorf("client %d: task %+v / %+v, want completed with alert %q", i, task, task.Result, want)
		}
	}
}

func TestHTTPFullQueue(t *testing.T) {
	g := newGate()
	api := newTestAPI(t, PoolConfig{Workers: 2, QueueCapacity: 1}, g)

	// Two tasks occupy both workers, one more fills the queue.
	api.create(t, sampleLogs...)
	api.create(t, sampleLogs...)
	g.waitStarted(t, 2)
	queued := api.create(t, sampleLogs...)

	rec := api.do(t, http.MethodPost, "/tasks", logsBody(sampleLogs...))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 (%s)", rec.Code, rec.Body)
	}
	if ra := rec.Header().Get("Retry-After"); ra == "" {
		t.Error("missing Retry-After header")
	}
	if msg := decodeError(t, rec.Body); !strings.Contains(msg, "queue is full") {
		t.Errorf("error = %q, want it to mention the full queue", msg)
	}
	if rec := api.do(t, http.MethodGet, "/tasks/task-4", ""); rec.Code != http.StatusNotFound {
		t.Errorf("rejected task was stored: %d %s", rec.Code, rec.Body)
	}
	if got := api.get(t, queued.ID); got.Status != "queued" {
		t.Errorf("queued task = %+v, want still queued", got)
	}

	g.open()
	api.drain(t)
	for _, id := range []string{"task-1", "task-2", "task-3"} {
		if got := api.get(t, id); got.Status != "completed" {
			t.Errorf("%s = %+v, want completed", id, got)
		}
	}
}

// The configured per-task timeout ends a slow task, which is marked failed
// and gets no result.
func TestTaskTimeout(t *testing.T) {
	api := newTestAPI(t, PoolConfig{
		Workers:       2,
		QueueCapacity: 4,
		TaskTimeout:   20 * time.Millisecond,
		LineCost:      time.Hour, // would never finish without the timeout
	}, nil)

	created := api.create(t, sampleLogs...)
	api.drain(t) // returns once the worker has given up on the task

	got := api.get(t, created.ID)
	if got.Status != "failed" || got.Result != nil {
		t.Fatalf("task = %+v, want failed without a result", got)
	}
	if !strings.Contains(got.Error, "timed out") {
		t.Errorf("error = %q, want a timeout reason", got.Error)
	}
}

func TestProcessContextCancellation(t *testing.T) {
	t.Run("canceled before start", func(t *testing.T) {
		repo, proc := newTestEnv(t)
		task, _ := proc.Submit("t1", sampleLogs)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := proc.ProcessContext(ctx, task); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		assertFailed(t, repo, "t1", "canceled")
	})

	t.Run("canceled during processing", func(t *testing.T) {
		repo, proc := newTestEnv(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var stateSeen TaskState
		proc.beforeAnalyze = func(_ context.Context, id string) error {
			stored, _ := repo.GetByID(id)
			stateSeen = stored.State
			cancel() // canceled midway through the work
			return nil
		}
		task, _ := proc.Submit("t1", sampleLogs)

		if err := proc.ProcessContext(ctx, task); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if stateSeen != StateProcessing {
			t.Fatalf("state during work = %s, want PROCESSING", stateSeen)
		}
		assertFailed(t, repo, "t1", "canceled")
		if task.State != StateFailed {
			t.Errorf("caller's task = %s, want FAILED", task.State)
		}
	})

	t.Run("deadline during processing", func(t *testing.T) {
		repo, proc := newTestEnv(t)
		proc.lineCost = time.Hour
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		task, _ := proc.Submit("t1", sampleLogs)

		if err := proc.ProcessContext(ctx, task); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
		assertFailed(t, repo, "t1", "timed out")
	})
}

func assertFailed(t *testing.T, repo TaskRepository, id, reason string) {
	t.Helper()
	stored, err := repo.GetByID(id)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != StateFailed || stored.Result != nil {
		t.Errorf("stored task = %+v, want FAILED without a result", stored)
	}
	if !strings.Contains(stored.FailureReason, reason) {
		t.Errorf("FailureReason = %q, want it to contain %q", stored.FailureReason, reason)
	}
}

// Shutdown rejects new work at once, waits for every accepted task, and
// returns only after all workers have exited.
func TestGracefulShutdownDrainsAcceptedTasks(t *testing.T) {
	g := newGate()
	api := newTestAPI(t, PoolConfig{Workers: 2, QueueCapacity: 4}, g)

	for range 4 {
		api.create(t, sampleLogs...)
	}
	g.waitStarted(t, 2) // two running, two still queued

	// Begin shutdown synchronously, then finish it in the background as
	// Shutdown would. Submissions must be refused from this point on.
	api.proc.beginShutdown()
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- api.proc.Shutdown(context.Background()) }()

	rec := api.do(t, http.MethodPost, "/tasks", logsBody(sampleLogs...))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("POST during shutdown = %d, want 503", rec.Code)
	}
	if msg := decodeError(t, rec.Body); !strings.Contains(msg, "shutting down") {
		t.Errorf("error = %q, want it to mention shutdown", msg)
	}
	if _, err := api.proc.SubmitAsync("late", sampleLogs); !errors.Is(err, ErrProcessorStopped) {
		t.Errorf("SubmitAsync during shutdown = %v, want ErrProcessorStopped", err)
	}

	// The gate is closed, so no task can finish: shutdown must still wait.
	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned %v before accepted tasks finished", err)
	default:
	}

	g.open()
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(safety):
		t.Fatal("Shutdown did not return")
	}
	assertWorkersExited(t, api.proc)

	for i := 1; i <= 4; i++ {
		if got := api.get(t, fmt.Sprintf("task-%d", i)); got.Status != "completed" {
			t.Errorf("task-%d = %+v, want completed", i, got)
		}
	}
	if err := api.proc.Shutdown(context.Background()); err != nil {
		t.Errorf("second Shutdown: %v", err)
	}
}

// When the shutdown deadline passes, the remaining tasks are canceled and
// failed (never completed), the workers still exit, and the timeout is
// reported.
func TestShutdownTimeoutCancelsRemainingTasks(t *testing.T) {
	g := newGate()
	api := newTestAPI(t, PoolConfig{Workers: 2, QueueCapacity: 4}, g)
	for range 3 {
		api.create(t, sampleLogs...)
	}
	g.waitStarted(t, 2) // the gate is never opened

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := api.proc.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want context.DeadlineExceeded", err)
	}
	assertWorkersExited(t, api.proc)

	for i := 1; i <= 3; i++ {
		got := api.get(t, fmt.Sprintf("task-%d", i))
		if got.Status != "failed" || got.Result != nil || !strings.Contains(got.Error, "canceled") {
			t.Errorf("task-%d = %+v, want failed (canceled) without a result", i, got)
		}
	}
}

func assertWorkersExited(t *testing.T, p *Processor) {
	t.Helper()
	select {
	case <-p.workersDone:
	default:
		t.Fatal("worker goroutines are still running after Shutdown returned")
	}
}

// End to end: a real listener, a real client, and shutdown by canceling the
// context, as SIGINT does in main.
func TestAppServeAndGracefulShutdown(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Pool = PoolConfig{Workers: 2, QueueCapacity: 8}
	app, ln := newTestApp(t, cfg)

	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- app.Serve(ctx, ln) }()

	url := "http://" + ln.Addr().String()
	resp, err := http.Post(url+"/tasks", "application/json", bytes.NewBufferString(logsBody(sampleLogs...)))
	if err != nil {
		t.Fatal(err)
	}
	created := decodeTask(t, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST = %d, want 202", resp.StatusCode)
	}

	stop()
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("Serve = %v, want nil", err)
		}
	case <-time.After(safety):
		t.Fatal("Serve did not return after shutdown")
	}

	assertWorkersExited(t, app.proc)
	task, err := app.proc.repo.GetByID(created.ID)
	if err != nil || task.State != StateCompleted {
		t.Errorf("accepted task = %+v, %v; want completed before exit", task, err)
	}
	if _, err := http.Post(url+"/tasks", "application/json", strings.NewReader(logsBody(sampleLogs...))); err == nil {
		t.Error("server still accepts connections after shutdown")
	}
}

func TestAppShutdownTimeout(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Pool = PoolConfig{Workers: 2, QueueCapacity: 8, LineCost: time.Hour}
	cfg.ShutdownTimeout = 20 * time.Millisecond
	app, ln := newTestApp(t, cfg)

	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- app.Serve(ctx, ln) }()

	resp, err := http.Post("http://"+ln.Addr().String()+"/tasks", "application/json", strings.NewReader(logsBody(sampleLogs...)))
	if err != nil {
		t.Fatal(err)
	}
	created := decodeTask(t, resp.Body)
	resp.Body.Close()

	stop()
	select {
	case err := <-served:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Serve = %v, want a shutdown deadline error", err)
		}
	case <-time.After(safety):
		t.Fatal("Serve did not return after the shutdown deadline")
	}
	assertWorkersExited(t, app.proc)
	if task, _ := app.proc.repo.GetByID(created.ID); task.State != StateFailed {
		t.Errorf("unfinished task = %s, want FAILED", task.State)
	}
}

func newTestApp(t *testing.T, cfg Config) (*App, net.Listener) {
	t.Helper()
	app, err := NewApp(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = app.proc.Stop()
		t.Fatal(err)
	}
	return app, ln
}
