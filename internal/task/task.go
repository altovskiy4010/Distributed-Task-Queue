package task

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
)

type TaskStatus string

const (
	PendingStatus   TaskStatus = "pending"
	RunningStatus   TaskStatus = "running"
	CompletedStatus TaskStatus = "completed"
	FailedStatus    TaskStatus = "failed"
)

type Task struct {
	ID         string
	Type       string
	Payload    json.RawMessage
	Status     TaskStatus
	CreatedAt  time.Time
	StartedAt  *time.Time
	FinishedAt *time.Time
	Error      string
}

func (t *Task) CloneTask() *Task {
	if t == nil {
		return nil
	}

	cloned := *t
	cloned.Payload = bytes.Clone(t.Payload)

	if t.StartedAt != nil {
		startedAt := *t.StartedAt
		cloned.StartedAt = &startedAt
	}
	if t.FinishedAt != nil {
		finishedAt := *t.FinishedAt
		cloned.FinishedAt = &finishedAt
	}

	return &cloned
}

func IsTaskTypeEmpty(taskType string) bool {
	return (strings.TrimSpace(taskType) == "")

}
