package queue

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	errs "github.com/altovskiy4010/Distributed-Task-Queue/internal/errors"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

type InMemoryQueue struct {
	tasks []*task.Task
}

func (q *InMemoryQueue) Enqueue(taskType string, payload json.RawMessage) (*task.Task, error) {
	taskUUID, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}

	if strings.TrimSpace(taskType) == "" {
		return nil, errs.EmptyTaskTypeError
	}

	if !json.Valid(payload) {
		return nil, errs.InvalidPayloadJSONError
	}

	taskID := taskUUID.String()

	newTask := &task.Task{
		ID:         taskID,
		Type:       taskType,
		Status:     task.PendingStatus,
		Payload:    bytes.Clone(payload),
		CreatedAt:  time.Now().UTC(),
		StartedAt:  nil,
		FinishedAt: nil,
		Error:      "",
	}

	q.tasks = append(q.tasks, newTask)

	return newTask.CloneTask(), nil
}

func (q *InMemoryQueue) Dequeue() (*task.Task, error) {
	var currentTask *task.Task

	for _, current := range q.tasks {
		if current.Status == task.PendingStatus {
			currentTask = current
			break
		}
	}

	if currentTask == nil {
		return nil, errs.EmptyQueueError
	}

	currentTask.Status = task.RunningStatus

	currentTime := time.Now().UTC()

	currentTask.StartedAt = &currentTime

	return currentTask.CloneTask(), nil
}

func (q *InMemoryQueue) Complete(taskID string) error {
	taskToComplete, err := q.getPointerByIDLocked(taskID)
	if err != nil {
		return err
	}

	if taskToComplete.Status != task.RunningStatus {
		return fmt.Errorf("can't complete task that isn't running: %w", errs.InvalidStateTransitionError)
	}

	taskToComplete.Status = task.CompletedStatus

	currentTime := time.Now().UTC()

	taskToComplete.FinishedAt = &currentTime

	return nil
}

func (q *InMemoryQueue) GetByID(taskID string) (*task.Task, error) {
	currentTask, err := q.getPointerByIDLocked(taskID)
	if err != nil {
		return nil, err
	}

	return currentTask.CloneTask(), nil
}

// Caller must hold q.mu
func (q *InMemoryQueue) getPointerByIDLocked(taskID string) (*task.Task, error) {
	for _, currentTask := range q.tasks {
		if currentTask.ID == taskID {

			return currentTask, nil
		}
	}

	return nil, errs.InvalidTaskIDError
}

func (q *InMemoryQueue) Fail(taskID, errorDescription string) error {
	taskToFail, err := q.getPointerByIDLocked(taskID)
	if err != nil {
		return err
	}

	if taskToFail.Status != task.RunningStatus {
		return fmt.Errorf("can't fail task that isn't running: %w", errs.InvalidStateTransitionError)
	}

	taskToFail.Status = task.FailedStatus

	currentTime := time.Now().UTC()

	taskToFail.FinishedAt = &currentTime

	taskToFail.Error = errorDescription

	return nil
}
