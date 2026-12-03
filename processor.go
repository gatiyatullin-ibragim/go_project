package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

var DefaultTriggerWords = []string{"timeout", "failed", "panic"}

// PoolConfig configures the worker pool started by Start.
type PoolConfig struct {
	Workers       int
	QueueCapacity int
	// TaskTimeout bounds the processing time of a single task taken from the
	// queue. Zero means no per-task timeout.
	TaskTimeout time.Duration
	// LineCost simulates expensive per-line analysis. The wait observes the
	// task context, so a slow task can be canceled or time out.
	LineCost time.Duration
}

type Processor struct {
	repo     TaskRepository
	triggers []string

	mu          sync.Mutex
	taskLocks   map[string]*sync.Mutex
	queue       chan string
	workers     int
	accepting   bool
	started     bool
	shutdown    bool
	workerGroup sync.WaitGroup
	workersDone chan struct{}

	// baseCtx is the parent context of every background task. It is not
	// derived from any HTTP request; it is canceled only when a shutdown
	// deadline expires, which aborts in-flight and still-queued work.
	baseCtx    context.Context
	cancelBase context.CancelFunc

	taskTimeout time.Duration
	lineCost    time.Duration

	// beforeAnalyze is a test hook called while a task is PROCESSING.
	// A non-nil error aborts the task. It must be set before Start.
	beforeAnalyze func(ctx context.Context, id string) error
}

func NewProcessor(repo TaskRepository, triggerWords ...string) (*Processor, error) {
	if repo == nil {
		return nil, ErrNilRepository
	}

	var triggers []string
	for _, w := range triggerWords {
		if w = strings.ToLower(strings.TrimSpace(w)); w != "" {
			triggers = append(triggers, w)
		}
	}
	if len(triggers) == 0 {
		triggers = append(triggers, DefaultTriggerWords...)
	}
	return &Processor{repo: repo, triggers: triggers, taskLocks: make(map[string]*sync.Mutex)}, nil
}

// StartWorkers starts a fixed worker pool and a bounded task queue.
func (p *Processor) StartWorkers(workerCount, queueCapacity int) error {
	return p.Start(PoolConfig{Workers: workerCount, QueueCapacity: queueCapacity})
}

// Start starts the worker pool described by cfg.
func (p *Processor) Start(cfg PoolConfig) error {
	if cfg.Workers < 2 || cfg.QueueCapacity < 1 || cfg.TaskTimeout < 0 || cfg.LineCost < 0 {
		return ErrInvalidWorkerPool
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return fmt.Errorf("worker pool already started")
	}
	p.queue = make(chan string, cfg.QueueCapacity)
	p.workers = cfg.Workers
	p.taskTimeout = cfg.TaskTimeout
	p.lineCost = cfg.LineCost
	p.baseCtx, p.cancelBase = context.WithCancel(context.Background())
	p.workersDone = make(chan struct{})
	p.accepting = true
	p.started = true
	p.workerGroup.Add(cfg.Workers)
	for i := 0; i < cfg.Workers; i++ {
		go p.worker()
	}
	go func() {
		p.workerGroup.Wait()
		close(p.workersDone)
	}()
	return nil
}

func (p *Processor) worker() {
	defer p.workerGroup.Done()
	for id := range p.queue {
		p.processQueued(id)
	}
}

// processQueued runs one queued task under its own context: a child of the
// pool's base context, with the configured timeout if there is one.
func (p *Processor) processQueued(id string) {
	ctx, cancel := p.baseCtx, context.CancelFunc(func() {})
	if p.taskTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, p.taskTimeout)
	}
	defer cancel()
	// Errors are already recorded in the task's state and FailureReason.
	_, _ = p.ProcessByIDContext(ctx, id)
}

// Enqueue accepts an existing pending task without waiting for processing.
// A full queue is rejected and leaves the task pending.
func (p *Processor) Enqueue(id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started || !p.accepting {
		return ErrProcessorStopped
	}

	// TryLock: if the task lock is held, the task is being processed right
	// now, so it is not pending. Never block here while holding p.mu.
	lock := p.taskLock(id)
	if !lock.TryLock() {
		return fmt.Errorf("task %q: %w", id, ErrInvalidTransition)
	}
	defer lock.Unlock()

	task, err := p.repo.GetByID(id)
	if err != nil {
		return err
	}
	if task.State != StatePending {
		return fmt.Errorf("task %q: %w", id, ErrInvalidTransition)
	}
	if len(p.queue) == cap(p.queue) {
		return fmt.Errorf("task %q: %w", id, ErrQueueFull)
	}

	task.State = StateQueued
	if err := p.repo.Save(task); err != nil {
		return fmt.Errorf("queue task: %w", err)
	}
	p.queue <- id
	return nil
}

// SubmitAsync creates a task and queues it for worker processing. It never
// waits for processing. When the queue is full it returns ErrQueueFull and
// stores nothing, so a rejected submission leaves no orphaned task behind.
func (p *Processor) SubmitAsync(id string, logs []string) (*Task, error) {
	task, err := NewTask(id, logs)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started || !p.accepting {
		return nil, ErrProcessorStopped
	}
	// Only senders hold p.mu, so the queue cannot fill up between this check
	// and the send below: the send never blocks.
	if len(p.queue) == cap(p.queue) {
		return nil, fmt.Errorf("task %q: %w", id, ErrQueueFull)
	}
	task.State = StateQueued
	if err := p.repo.Create(task); err != nil {
		return nil, err
	}
	p.queue <- id
	return task, nil
}

// Stop stops accepting tasks, drains accepted work, and waits for workers
// without a deadline.
func (p *Processor) Stop() error {
	return p.Shutdown(context.Background())
}

// Shutdown stops accepting new tasks and waits until the workers have
// processed every accepted task. If ctx ends first, the pool's base context
// is canceled: the running tasks and the ones still queued are marked FAILED
// (never COMPLETED), the workers exit, and the context's error is returned.
// Calling Shutdown more than once is safe.
func (p *Processor) Shutdown(ctx context.Context) error {
	done := p.beginShutdown()
	if done == nil {
		return nil
	}

	select {
	case <-done:
		p.cancelBase()
		return nil
	case <-ctx.Done():
		p.cancelBase()
		// Workers observe the canceled context and finish quickly: each
		// remaining task is failed instead of being processed.
		<-done
		return fmt.Errorf("worker pool shutdown: %w", ctx.Err())
	}
}

// beginShutdown stops accepting tasks and closes the queue without waiting.
// It returns a channel closed once every worker has exited, or nil if the
// pool was never started.
func (p *Processor) beginShutdown() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started {
		return nil
	}
	if !p.shutdown {
		p.accepting = false
		p.shutdown = true
		// Safe: senders check accepting under p.mu before sending.
		close(p.queue)
	}
	return p.workersDone
}

func (p *Processor) taskLock(id string) *sync.Mutex {
	lock, ok := p.taskLocks[id]
	if !ok {
		lock = &sync.Mutex{}
		p.taskLocks[id] = lock
	}
	return lock
}

func (p *Processor) Submit(id string, logs []string) (*Task, error) {
	task, err := NewTask(id, logs)
	if err != nil {
		return nil, err
	}
	if err := p.repo.Create(task); err != nil {
		return nil, err
	}
	return task, nil
}

func (p *Processor) ProcessByID(id string) (*Task, error) {
	return p.ProcessByIDContext(context.Background(), id)
}

func (p *Processor) ProcessByIDContext(ctx context.Context, id string) (*Task, error) {
	task, err := p.repo.GetByID(id)
	if err != nil {
		return nil, err
	}
	if err := p.ProcessContext(ctx, task); err != nil {
		return task, err
	}
	return task, nil
}

func (p *Processor) Process(task *Task) error {
	return p.ProcessContext(context.Background(), task)
}

// ProcessContext processes a task. If ctx is canceled or its deadline passes
// before the analysis finishes, the task is marked FAILED with the reason and
// no result is stored.
func (p *Processor) ProcessContext(ctx context.Context, task *Task) error {
	if task == nil {
		return ErrNilTask
	}
	if task.State != StatePending && task.State != StateQueued {
		return fmt.Errorf("task %q: %s -> %s: %w", task.ID, task.State, StateProcessing, ErrInvalidTransition)
	}

	p.mu.Lock()
	lock := p.taskLock(task.ID)
	p.mu.Unlock()
	lock.Lock()
	defer lock.Unlock()

	current, err := p.repo.GetByID(task.ID)
	if err != nil {
		return err
	}
	work := current.Clone()

	// A task still waiting in the queue when shutdown aborts the pool goes
	// straight to FAILED (QUEUED -> FAILED).
	if err := ctx.Err(); err != nil && work.State.CanTransitionTo(StateFailed) {
		return p.reject(task, work, abortCause(err))
	}

	if err := work.TransitionTo(StateProcessing); err != nil {
		return err
	}

	entries, err := ParseBatch(work.Logs)
	if err != nil {
		return p.reject(task, work, err)
	}

	if err := p.repo.Save(work); err != nil {
		return fmt.Errorf("persist processing state: %w", err)
	}

	result, err := p.analyze(ctx, work.ID, entries)
	if err != nil {
		return p.reject(task, work, err)
	}
	work.Result = result
	if err := work.TransitionTo(StateCompleted); err != nil {
		return err
	}
	if err := p.repo.Save(work); err != nil {
		return fmt.Errorf("persist result: %w", err)
	}

	*task = *work
	return nil
}

func abortCause(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("processing timed out: %w", err)
	}
	return fmt.Errorf("processing canceled: %w", err)
}

func (p *Processor) reject(task, work *Task, cause error) error {
	if err := work.TransitionTo(StateFailed); err != nil {
		return err
	}
	work.Result = nil
	work.FailureReason = cause.Error()
	if err := p.repo.Save(work); err != nil {
		return fmt.Errorf("persist failed state: %w", err)
	}
	*task = *work
	return fmt.Errorf("task %q rejected: %w", task.ID, cause)
}

// analyze counts levels and trigger-word alerts. It checks ctx before each
// line, so a canceled or timed-out task stops early and returns an error.
func (p *Processor) analyze(ctx context.Context, id string, entries []LogEntry) (*Result, error) {
	if p.beforeAnalyze != nil {
		if err := p.beforeAnalyze(ctx, id); err != nil {
			return nil, abortCause(err)
		}
	}

	res := &Result{
		TotalLines: len(entries),
		Stats:      make(map[LogLevel]int, len(AllLevels)),
	}
	for _, level := range AllLevels {
		res.Stats[level] = 0
	}

	for i, e := range entries {
		if err := p.lineWork(ctx); err != nil {
			return nil, abortCause(err)
		}
		res.Stats[e.Level]++

		lowered := strings.ToLower(e.Message)
		for _, trigger := range p.triggers {
			if strings.Contains(lowered, trigger) {
				res.Alerts = append(res.Alerts, Alert{
					LineNumber: i + 1,
					Level:      e.Level,
					Trigger:    trigger,
					Message:    e.Message,
				})
			}
		}
	}
	return res, nil
}

// lineWork simulates the cost of analysing one line and stops waiting as
// soon as ctx is done.
func (p *Processor) lineWork(ctx context.Context) error {
	if p.lineCost <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(p.lineCost)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
