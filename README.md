# Concurrent log task processor

This application stores log-analysis tasks in memory. Each task is parsed and
its log levels and trigger-word alerts are recorded in a `Result`.

## Concurrency design

`StartWorkers(workers, queueCapacity)` starts a fixed worker pool (at least two
workers) and a bounded channel queue. `Submit` creates a pending task,
`Enqueue` accepts an existing pending task, and `SubmitAsync` creates and
queues a task without waiting for processing. A full queue returns
`ErrQueueFull` and leaves the task pending.

Tasks move through `PENDING -> QUEUED -> PROCESSING -> COMPLETED` (or
`FAILED`). Per-task mutexes prevent duplicate processing, while the repository
uses an `RWMutex` to protect the task map and stored copies. `Stop` rejects new
submissions, drains accepted queue entries, and waits for all workers; calling
it again is safe.

Run the application and checks with:

```bash
go run .
go test ./...
go test -race ./...
go vet ./...
```
