package transport

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
	"github.com/go-chi/chi/v5"
	chi_middleware "github.com/go-chi/chi/v5/middleware"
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
		chi_middleware.RequestSize(1<<20),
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

	WriteJSON(w, http.StatusOK, toTaskResponse(task))
}

func (h *TaskHandler) CreateTask(w http.ResponseWriter, r *http.Request) {
	var TaskDTO CreateTaskRequest

	if err := decodeJSON(r, &TaskDTO); err != nil {
		writeDecodeError(w, err)
		return
	}

	task, err := h.service.CreateTask(TaskDTO.Type, TaskDTO.Payload)
	if err != nil {
		ErrorJSON(w, HTTPStatusFromError(err), err.Error())
		return
	}

	WriteJSON(w, http.StatusCreated, toTaskResponse(task))
}
