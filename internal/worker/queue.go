package worker

import "github.com/altovskiy4010/Distributed-Task-Queue/internal/task"

type Queue interface {
	// Dequeue returns nil, false, nil when no task is available.
	Dequeue() (*task.Task, bool, error)
	Complete(taskID string) error
	Fail(taskID, errorDescription string) error
}
