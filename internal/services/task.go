package services

import (
	"context"
	"encoding/json"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

type TaskQueue interface {
	Enqueue(ctx context.Context, taskType string, payload json.RawMessage) (*task.Task, error)
	GetByID(ctx context.Context, taskID string) (*task.Task, error)
}

type TaskService struct {
	queue TaskQueue
}

// todo: add taskQueue param validation
func NewTaskService(q TaskQueue) (*TaskService, error) {
	return &TaskService{
		queue: q,
	}, nil
}

func (s *TaskService) CreateTask(ctx context.Context, taskType string, payload json.RawMessage) (*task.Task, error) {
	return s.queue.Enqueue(ctx, taskType, payload)
}

func (s *TaskService) GetTask(ctx context.Context, id string) (*task.Task, error) {
	return s.queue.GetByID(ctx, id)
}
