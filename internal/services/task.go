package services

import (
	"encoding/json"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

type TaskQueue interface {
	Enqueue(taskType string, payload json.RawMessage) (*task.Task, error)
	GetByID(taskID string) (*task.Task, error)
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

func (s *TaskService) CreateTask(taskType string, payload json.RawMessage) (*task.Task, error) {
	return s.queue.Enqueue(taskType, payload)
}

func (s *TaskService) GetTask(id string) (*task.Task, error) {
	return s.queue.GetByID(id)
}
