package worker

import (
	"context"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

type Queue interface {
	// Dequeue returns nil, false, nil when no task is available.
	Dequeue() (*task.Task, bool, error)
	Complete(ctx context.Context, taskID string) error
	Fail(ctx context.Context, taskID, errorDescription string) error
}
