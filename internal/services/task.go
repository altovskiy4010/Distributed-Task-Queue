package services

import (
	"bytes"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

func CloneTask(src *task.Task) *task.Task {
	if src == nil {
		return nil
	}

	cloned := *src
	cloned.Payload = bytes.Clone(src.Payload)

	if src.StartedAt != nil {
		startedAt := *src.StartedAt
		cloned.StartedAt = &startedAt
	}
	if src.FinishedAt != nil {
		finishedAt := *src.FinishedAt
		cloned.FinishedAt = &finishedAt
	}

	return &cloned
}
