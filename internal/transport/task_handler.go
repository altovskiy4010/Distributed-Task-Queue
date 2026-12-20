package transport

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/transport/middleware"
	chi_middleware "github.com/go-chi/chi/middleware"
	"github.com/go-chi/chi/v5"
)

type TaskService interface {
	CreateTask(taskType string, payload json.RawMessage) (*task.Task, error)
	GetTask(id string) (*task.Task, error)
}

type TaskHandler struct {
	service TaskService
	router  *chi.Mux
}

func NewTaskHandler(s TaskService) *chi.Mux {
	router := chi.NewRouter()

	handler := &TaskHandler{
		service: s,
		router:  router,
	}

	router.Use(
		chi_middleware.RequestID,
		chi_middleware.Logger,
		chi_middleware.Recoverer,
		chi_middleware.Timeout(3*time.Second),
		middleware.LimitRequestSize(1<<20),
		chi_middleware.Heartbeat("/ping"),
	)

	router.Route("/api/v1", func(r chi.Router) {
		r.Use(chi_middleware.AllowContentType("application/json"))

		r.Get("/tasks/{id}", handler.GetTask)
		r.Post("/tasks", handler.CreateTask)
	})

	return router
}

func (h *TaskHandler) GetTask(w http.ResponseWriter, r *http.Request) {
	idStr := chi.URLParam(r, "id")

	if idStr == "" {
		ErrorJSON(w, HTTPStatusFromError(ErrInvalidIdParam), "empty id parameter")
		return
	}

	task, err := h.service.GetTask(idStr)
	if err != nil {
		ErrorJSON(w, HTTPStatusFromError(err), err.Error())
		return
	}

	WriteJSON(w, http.StatusOK, TaskResponse{
		ID:         task.ID,
		Type:       task.Type,
		Payload:    task.Payload,
		Status:     task.Status,
		CreatedAt:  task.CreatedAt,
		StartedAt:  task.StartedAt,
		FinishedAt: task.FinishedAt,
	})
}

func (h *TaskHandler) CreateTask(w http.ResponseWriter, r *http.Request) {
	var TaskDTO CreateTaskRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&TaskDTO); err != nil {
		var MaxBytesError *http.MaxBytesError
		if errors.As(err, &MaxBytesError) {
			ErrorJSON(w, http.StatusRequestEntityTooLarge, "request entity is too large")
			return
		}

		ErrorJSON(w, HTTPStatusFromError(err), fmt.Errorf("invalid json: %w", err).Error())
		return
	}

	if err := decoder.Decode(&struct{}{}); err != nil && err != io.EOF {
		ErrorJSON(w, http.StatusBadRequest, "requested body must contain only one JSON object")
		return
	}

	task, err := h.service.CreateTask(TaskDTO.Type, TaskDTO.Payload)
	if err != nil {
		ErrorJSON(w, HTTPStatusFromError(err), err.Error())
		return
	}

	WriteJSON(w, http.StatusOK, TaskResponse{
		ID:         task.ID,
		Type:       task.Type,
		Payload:    task.Payload,
		Status:     task.Status,
		CreatedAt:  task.CreatedAt,
		StartedAt:  task.StartedAt,
		FinishedAt: task.FinishedAt,
	})
}
