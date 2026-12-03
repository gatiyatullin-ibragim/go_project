package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"strings"
	"sync/atomic"
)

const (
	maxRequestBody = 1 << 20 // 1 MiB
	maxLogLines    = 10_000
)

// Server exposes the processor over HTTP. Handlers only validate input,
// enqueue tasks and read task state: all processing happens in the worker
// pool.
type Server struct {
	proc   *Processor
	repo   TaskRepository
	nextID atomic.Uint64
	logger *log.Logger
}

func NewServer(proc *Processor, repo TaskRepository, logger *log.Logger) *Server {
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	return &Server{proc: proc, repo: repo, logger: logger}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", s.handleCreateTask)
	mux.HandleFunc("GET /tasks/{id}", s.handleGetTask)
	return mux
}

type createTaskRequest struct {
	Logs []string `json:"logs"`
}

type taskResponse struct {
	ID     string          `json:"id"`
	Status string          `json:"status"`
	Result *resultResponse `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

type resultResponse struct {
	TotalLines int             `json:"total_lines"`
	Stats      map[string]int  `json:"stats"`
	Alerts     []alertResponse `json:"alerts"`
}

type alertResponse struct {
	Line    int    `json:"line"`
	Level   string `json:"level"`
	Trigger string `json:"trigger"`
	Message string `json:"message"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func (s *Server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	if ct := r.Header.Get("Content-Type"); ct != "" {
		if mt, _, err := mime.ParseMediaType(ct); err != nil || mt != "application/json" {
			writeError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
			return
		}
	}

	var req createTaskRequest
	if status, err := decodeJSON(w, r, &req); err != nil {
		writeError(w, status, err.Error())
		return
	}
	if len(req.Logs) > maxLogLines {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("at most %d log lines are allowed", maxLogLines))
		return
	}
	// Validate up front so the client learns about bad input immediately.
	// The worker parses again as part of the domain processing.
	if _, err := ParseBatch(req.Logs); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	id := fmt.Sprintf("task-%d", s.nextID.Add(1))
	// SubmitAsync only enqueues the task ID. The task never sees r.Context(),
	// so the end of this request cannot cancel the background work.
	task, err := s.proc.SubmitAsync(id, req.Logs)
	switch {
	case err == nil:
	case errors.Is(err, ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "task queue is full, retry later")
		return
	case errors.Is(err, ErrProcessorStopped):
		writeError(w, http.StatusServiceUnavailable, "server is shutting down, not accepting tasks")
		return
	default:
		s.logger.Printf("submit %s: %v", id, err)
		writeError(w, http.StatusInternalServerError, "could not submit task")
		return
	}

	w.Header().Set("Location", "/tasks/"+task.ID)
	writeJSON(w, http.StatusAccepted, toTaskResponse(task))
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	task, err := s.repo.GetByID(id)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, toTaskResponse(task))
	case errors.Is(err, ErrTaskNotFound):
		writeError(w, http.StatusNotFound, fmt.Sprintf("task %q not found", id))
	default:
		s.logger.Printf("get %s: %v", id, err)
		writeError(w, http.StatusInternalServerError, "could not load task")
	}
}

// decodeJSON decodes exactly one JSON object with known fields from the
// request body and returns the HTTP status to use on failure.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) (int, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var tooLarge *http.MaxBytesError
		switch {
		case errors.As(err, &tooLarge):
			return http.StatusRequestEntityTooLarge, fmt.Errorf("request body exceeds %d bytes", tooLarge.Limit)
		case errors.Is(err, io.EOF):
			return http.StatusBadRequest, errors.New("request body is empty")
		default:
			return http.StatusBadRequest, fmt.Errorf("malformed JSON: %v", err)
		}
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return http.StatusBadRequest, errors.New("malformed JSON: body must contain a single JSON object")
	}
	return 0, nil
}

func toTaskResponse(t *Task) taskResponse {
	resp := taskResponse{
		ID:     t.ID,
		Status: strings.ToLower(string(t.State)),
		Error:  t.FailureReason,
	}
	if t.Result != nil {
		res := &resultResponse{
			TotalLines: t.Result.TotalLines,
			Stats:      make(map[string]int, len(t.Result.Stats)),
			Alerts:     make([]alertResponse, 0, len(t.Result.Alerts)),
		}
		for level, n := range t.Result.Stats {
			res.Stats[string(level)] = n
		}
		for _, a := range t.Result.Alerts {
			res.Alerts = append(res.Alerts, alertResponse{
				Line: a.LineNumber, Level: string(a.Level), Trigger: a.Trigger, Message: a.Message,
			})
		}
		resp.Result = res
	}
	return resp
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}
