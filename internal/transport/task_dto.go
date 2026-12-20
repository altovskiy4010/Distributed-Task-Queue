package transport

import (
	"encoding/json"
	"time"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

type CreateTaskRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type TaskResponse struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	Status     task.TaskStatus `json:"status"`
	CreatedAt  time.Time       `json:"created_at"`
	StartedAt  *time.Time      `json:"started_at"`
	FinishedAt *time.Time      `json:"finished_at"`
	Error      string          `json:"error"`
}

func toTaskResponse(task *task.Task) TaskResponse {
	return TaskResponse{
		ID:         task.ID,
		Type:       task.Type,
		Payload:    task.Payload,
		Status:     task.Status,
		CreatedAt:  task.CreatedAt,
		StartedAt:  task.StartedAt,
		FinishedAt: task.FinishedAt,
		Error:      task.Error,
	}
}
