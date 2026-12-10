package queue

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	errs "github.com/altovskiy4010/Distributed-Task-Queue/internal/errors"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

type InMemoryQueue []*task.Task

func (q *InMemoryQueue) Enqueue(taskType string, payload json.RawMessage) error {
	taskUUID, err := uuid.NewV7()
	if err != nil {
		return err
	}

	taskID := taskUUID.String()

	*q = append(*q, &task.Task{
		ID:         taskID,
		Type:       taskType,
		Status:     task.PendingStatus,
		Payload:    payload,
		CreatedAt:  time.Now().UTC(),
		StartedAt:  nil,
		FinishedAt: nil,
		Error:      "",
	})

	return nil
}

func (q *InMemoryQueue) Dequeue() (*task.Task, error) {
	if len(*q) == 0 {
		return nil, errs.EmptyQueueError
	}

	currentTask := (*q)[0]
	*q = (*q)[1:]

	currentTask.Status = task.RunningStatus

	currentTime := time.Now().UTC()

	currentTask.StartedAt = &currentTime

	*q = append(*q, currentTask)

	return currentTask, nil
}

func (q *InMemoryQueue) Complete(taskID string) error {
	taskToComplete, err := q.GetByID(taskID)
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
	for _, currentTask := range *q {
		if currentTask.ID == taskID {
			return currentTask, nil

		}
	}

	return nil, errors.New("no task with given ID in queue")
}

func (q *InMemoryQueue) Fail(taskID, errorDescription string) error {
	taskToFail, err := q.GetByID(taskID)
	if err != nil {
		return err
	}

	if taskToFail.Status != task.RunningStatus {
		return errors.New("can't fail task that isn't running")
	}

	taskToFail.Status = task.FailedStatus

	currentTime := time.Now().UTC()

	taskToFail.FinishedAt = &currentTime

	taskToFail.Error = errorDescription

	return nil
}
