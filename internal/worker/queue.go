package worker

import "github.com/altovskiy4010/Distributed-Task-Queue/internal/task"

type Queue interface {
	Dequeue() (*task.Task, error)
	Complete(taskID string) error
	Fail(taskID, errorDescription string) error
}
