package main

import (
	"fmt"
	"strings"
	"sync"
)

var DefaultTriggerWords = []string{"timeout", "failed", "panic"}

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
	if workerCount < 2 || queueCapacity < 1 {
		return ErrInvalidWorkerPool
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return fmt.Errorf("worker pool already started")
	}
	p.queue = make(chan string, queueCapacity)
	p.workers = workerCount
	p.accepting = true
	p.started = true
	p.workerGroup.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go p.worker()
	}
	return nil
}

func (p *Processor) worker() {
	defer p.workerGroup.Done()
	for id := range p.queue {
		_, _ = p.ProcessByID(id)
	}
}

// Enqueue accepts an existing pending task without waiting for processing.
// A full queue is rejected and leaves the task pending.
func (p *Processor) Enqueue(id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started || !p.accepting {
		return ErrProcessorStopped
	}

	task, err := p.repo.GetByID(id)
	if err != nil {
		return err
	}
	lock := p.taskLock(id)
	lock.Lock()
	defer lock.Unlock()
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

// SubmitAsync creates a task and queues it for worker processing.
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
	if err := p.repo.Create(task); err != nil {
		return nil, err
	}
	if len(p.queue) == cap(p.queue) {
		return task, fmt.Errorf("task %q: %w", id, ErrQueueFull)
	}
	task.State = StateQueued
	if err := p.repo.Save(task); err != nil {
		return nil, fmt.Errorf("queue task: %w", err)
	}
	p.queue <- id
	return task, nil
}

// Stop stops accepting tasks, drains accepted work, and waits for workers.
func (p *Processor) Stop() error {
	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return nil
	}
	if p.shutdown {
		p.mu.Unlock()
		p.workerGroup.Wait()
		return nil
	}
	p.accepting = false
	p.shutdown = true
	close(p.queue)
	p.mu.Unlock()
	p.workerGroup.Wait()
	return nil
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
	task, err := p.repo.GetByID(id)
	if err != nil {
		return nil, err
	}
	if err := p.Process(task); err != nil {
		return task, err
	}
	return task, nil
}

func (p *Processor) Process(task *Task) error {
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

	work.Result = p.analyze(entries)
	if err := work.TransitionTo(StateCompleted); err != nil {
		return err
	}
	if err := p.repo.Save(work); err != nil {
		return fmt.Errorf("persist result: %w", err)
	}

	*task = *work
	return nil
}

func (p *Processor) reject(task, work *Task, cause error) error {
	if err := work.TransitionTo(StateFailed); err != nil {
		return err
	}
	work.FailureReason = cause.Error()
	if err := p.repo.Save(work); err != nil {
		return fmt.Errorf("persist failed state: %w", err)
	}
	*task = *work
	return fmt.Errorf("task %q rejected: %w", task.ID, cause)
}

func (p *Processor) analyze(entries []LogEntry) *Result {
	res := &Result{
		TotalLines: len(entries),
		Stats:      make(map[LogLevel]int, len(AllLevels)),
	}
	for _, level := range AllLevels {
		res.Stats[level] = 0
	}

	for i, e := range entries {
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
	return res
}
