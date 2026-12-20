package transport

import (
	"encoding/json"
	"net/http"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
	"github.com/go-chi/chi/v5"
)

type TaskService interface {
	CreateTask(taskType string, payload json.RawMessage) (*task.Task, error)
	GetTask(id string) (*task.Task, error)
}

type TaskHandler struct {
	service TaskService
}

func NewTaskHandler(s TaskService) *TaskHandler {
	return &TaskHandler{
		service: s,
	}
}

func (h *TaskHandler) GetTask(w http.ResponseWriter, r *http.Request) {
	idStr := chi.URLParam(r, "id")

	if idStr == "" {
		ErrorJSON(w, HTTPStatusFromError(ErrInvalidIdParam), "empty id parameter")
		return
	}

	task, err := h.service.GetTask(idStr)
	if err != nil {
		writeServiceError(w, err)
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
		writeServiceError(w, err)
		return
	}

	WriteJSON(w, http.StatusCreated, toTaskResponse(task))
}
