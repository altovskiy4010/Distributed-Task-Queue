package task

import (
	"encoding/json"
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
