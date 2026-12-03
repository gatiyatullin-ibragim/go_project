# Concurrent log task processor

An HTTP service that analyses batches of log lines in the background. Each
line has the form `[LEVEL] YYYY-MM-DD message` (`LEVEL` is `INFO`, `WARN` or
`ERROR`). A task counts the lines per level and raises an alert for every
line whose message contains a trigger word (`timeout`, `failed`, `panic`;
matched case-insensitively).

Standard library only. Go 1.22+ is required for the `net/http` method and
path patterns. The module declares `go 1.27`.

## Build and run

```bash
go build -o logstream .
./logstream                       # listens on :8080
./logstream -addr :9000 -workers 8 -queue 500 -task-timeout 5s -shutdown-timeout 20s
go run . -line-cost 500ms         # make each line slow, to watch states change
```

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `:8080` | listen address |
| `-workers` | `4` | worker goroutines (at least 2) |
| `-queue` | `100` | capacity of the bounded task queue |
| `-task-timeout` | `10s` | maximum processing time per task (`0` = none) |
| `-line-cost` | `0` | simulated processing time per log line |
| `-shutdown-timeout` | `15s` | maximum time for a graceful shutdown |

Stop the server with `Ctrl+C` (SIGINT) or SIGTERM.

## HTTP API

### `POST /tasks`: create a task

The request body must be a JSON object with a non-empty `logs` array. If a
`Content-Type` header is sent, it must be `application/json`.

```bash
curl -i -X POST localhost:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"logs":["[INFO] 2026-10-15 Service started","[ERROR] 2026-10-15 DB connection timeout"]}'
```

```
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/task-1

{"id":"task-1","status":"queued"}
```

| Status | When |
|---|---|
| `202 Accepted` | task stored and queued; processing happens later |
| `400 Bad Request` | malformed JSON, unknown field, empty body, extra data after the object, empty `logs`, an invalid log line, more than 10 000 lines |
| `413 Request Entity Too Large` | body larger than 1 MiB |
| `415 Unsupported Media Type` | `Content-Type` is not `application/json` |
| `503 Service Unavailable` | queue full (sent with `Retry-After: 1`), or server shutting down |

Errors always have the shape `{"error": "..."}`, for example:

```json
{"error":"line 2: invalid log line: unknown level \"DEBUG\""}
```

### `GET /tasks/{id}`: get a task

```bash
curl localhost:8080/tasks/task-1
```

```json
{
  "id": "task-1",
  "status": "completed",
  "result": {
    "total_lines": 2,
    "stats": {"ERROR": 1, "INFO": 1, "WARN": 0},
    "alerts": [
      {"line": 2, "level": "ERROR", "trigger": "timeout", "message": "DB connection timeout"}
    ]
  }
}
```

`status` is `queued`, `processing`, `completed` or `failed`. `result` is
present only when the status is `completed`. A failed task has an `error`
field instead, for example
`{"id":"task-7","status":"failed","error":"processing timed out: context deadline exceeded"}`.
An unknown id returns `404 Not Found` with `{"error":"task \"x\" not found"}`.
Any other method on these paths returns `405 Method Not Allowed`.

## How the API uses the worker pool

```
POST /tasks ─► validate JSON & log lines ─► Processor.SubmitAsync ─► bounded queue (chan string)
                                                │                         │
                                         store task as QUEUED       N worker goroutines
                                         202 {"id", "queued"}       ProcessContext → repository
GET /tasks/{id} ─────────────────────────────► repository (RWMutex, returns copies)
```

* Handlers never process tasks. `POST` validates the input, gives the task a
  unique id (`task-N` from an atomic counter), and calls `SubmitAsync`.
  `SubmitAsync` stores the task as `QUEUED` and pushes its id onto the queue.
  It never blocks: under the processor mutex, a full queue is detected and
  returned as `ErrQueueFull` → `503`, and nothing is stored.
* Workers read ids from the queue and run the analysis. Each step
  (`QUEUED → PROCESSING → COMPLETED/FAILED`) is saved to the in-memory
  repository. `GET` reads a copy of the task from it.
* Concurrency safety: the repository uses a `sync.RWMutex` and returns deep
  copies. A per-task mutex stops one task from being processed twice. Only
  senders take the processor mutex, and shutdown closes the queue under that
  same mutex, so a send on the closed channel cannot happen.

## Cancellation and timeouts

* Each queued task runs under its own context. That context is a child of a
  pool-wide base context and has the `-task-timeout` deadline
  (`context.WithTimeout`). The analysis checks the context before each line,
  and the simulated per-line cost waits in a `select` on `ctx.Done()`.
* If the context is canceled or its deadline passes, the task goes to
  `FAILED` with no result. `FailureReason` says
  `processing timed out: …` or `processing canceled: …`. A task whose
  context ends is never marked `COMPLETED`. A task still in the queue when
  its context is already canceled goes straight from `QUEUED` to `FAILED`.
* The request context does not reach the background task. The handler only
  enqueues an id. The worker builds the task's context from the pool's base
  context, which belongs to the processor, not to the HTTP request. A client
  that disconnects after the `202` does not cancel its task (tested in
  `TestHTTPRequestContextDoesNotCancelTask`).
* The HTTP server also has read, write and idle timeouts, so a slow client
  cannot hold a connection open indefinitely.

## Graceful shutdown

On SIGINT/SIGTERM (`signal.NotifyContext`), `App.Serve` runs one shutdown
under a single `-shutdown-timeout` deadline:

1. `http.Server.Shutdown` closes the listener, so no new requests and no new
   tasks arrive, then waits for requests already in progress.
2. `Processor.Shutdown(ctx)` sets `accepting = false`, so any late
   `SubmitAsync` gets `ErrProcessorStopped` → `503`. It then closes the queue.
   Workers finish every task already accepted and exit when the queue is
   empty, and `Shutdown` waits for them through a `WaitGroup`.
3. If the deadline expires first, the pool's base context is canceled.
   Running tasks stop at their next check, and the tasks still queued are
   marked `FAILED (canceled)`. No task is left `QUEUED` or `PROCESSING`, and
   no worker goroutine leaks. `Shutdown` waits until the workers have exited,
   then returns `context.DeadlineExceeded`, which is logged and becomes the
   process's exit error (status 1).

Calling `Shutdown` or `Stop` more than once is safe.

## Tests

```bash
go test ./...
go test -race ./...
go test -race -count=20 ./...   # check for flaky tests
go vet ./...
gofmt -l .                      # prints nothing
```

* `processor_test.go` holds the Checkpoint 1 and 2 tests: parsing, state
  machine, repository copies, worker pool, full queue.
* `server_test.go` holds the Checkpoint 3 tests: create, invalid input and
  malformed JSON, get existing and missing tasks, status codes and bodies,
  states seen over HTTP during asynchronous processing, 50 concurrent clients,
  full queue `503`, task timeout, cancellation before and during processing,
  draining shutdown, shutdown deadline, rejection after shutdown begins,
  worker termination, and an end-to-end run on a real listener.

The tests do not wait with `time.Sleep`. A test hook (`beforeAnalyze`) holds
workers at a "gate" and reports each task that reaches it, so a test knows
exactly when tasks are running, queued or finished. The tests that check
timeouts wait for real context deadlines.
