package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresQueue struct {
	db *pgxpool.Pool
}

func NewPostgresQueue(pool *pgxpool.Pool) *PostgresQueue {
	return &PostgresQueue{
		db: pool,
	}
}

func (q *PostgresQueue) Enqueue(ctx context.Context, taskType string, payload json.RawMessage) (*task.Task, error) {
	if task.IsTaskTypeEmpty(taskType) {
		return nil, task.ErrEmptyTaskType
	}

	if !json.Valid(payload) {
		return nil, task.ErrInvalidPayload
	}

	taskUUID, err := uuid.NewV7()

	if err != nil {
		return nil, fmt.Errorf("unable to give an id for task: %w\n", err)
	}

	queryStr := `
		INSERT INTO tasks 
		(id, type, payload) 
		values ($1, $2, $3)
		RETURNING id, type, 
		payload, status, created_at, 
		started_at, finished_at, error
		`

	return q.scanTask(q.db.QueryRow(ctx, queryStr, taskUUID.String(), taskType, payload))

}

// func (q *PostgresQueue) Dequeue() (*task.Task, bool, error)

func (q *PostgresQueue) GetByID(ctx context.Context, taskID string) (*task.Task, error) {
	id, err := uuid.Parse(taskID)

	if err != nil {
		return nil, task.ErrInvalidTaskUUID
	}

	queryStr := `
		SELECT 
		id, type, payload, status, created_at, 
		started_at, finished_at, error
		FROM tasks 
		WHERE id = $1
		`

	return q.scanTask(q.db.QueryRow(ctx, queryStr, id.String()))
}

func (q *PostgresQueue) Complete(ctx context.Context, taskID string) error {
	id, err := uuid.Parse(taskID)

	if err != nil {
		return task.ErrInvalidTaskUUID
	}

	queryStr := `
		UPDATE tasks
		SET status = 'completed',
		finished_at = NOW()
		WHERE id = $1
		and status = 'running'
		`

	tag, err := q.db.Exec(ctx, queryStr, id.String())

	if err != nil {
		return fmt.Errorf("error occurred while changing task status to 'completed': %w", err)
	}

	if tag.RowsAffected() == 0 {
		_, err := q.GetByID(ctx, taskID)
		if err != nil && errors.Is(err, pgx.ErrNoRows) {
			return task.ErrTaskNotFound
		}

		return ErrInvalidStateTransition
	}

	return nil
}

func (q *PostgresQueue) Fail(ctx context.Context, taskID, errorDescription string) error {
	id, err := uuid.Parse(taskID)

	if err != nil {
		return task.ErrInvalidTaskUUID
	}

	queryStr := `
		UPDATE tasks
		SET status = 'failed',
		finished_at = NOW(),
		error = $1
		WHERE id = $2
		and status = 'running'
		`

	tag, err := q.db.Exec(ctx, queryStr, errorDescription, id.String())

	if err != nil {
		return fmt.Errorf("error occurred while changing task status to 'failed': %w", err)
	}

	if tag.RowsAffected() == 0 {
		_, err := q.GetByID(ctx, taskID)
		if err != nil && errors.Is(err, pgx.ErrNoRows) {
			return task.ErrTaskNotFound
		}

		return ErrInvalidStateTransition
	}

	return nil
}

func (q *PostgresQueue) scanTask(row pgx.Row) (*task.Task, error) {
	var taskCopy task.Task

	err := row.Scan(
		&taskCopy.ID,
		&taskCopy.Type,
		&taskCopy.Payload,
		&taskCopy.Status,
		&taskCopy.CreatedAt,
		&taskCopy.StartedAt,
		&taskCopy.FinishedAt,
		&taskCopy.Error,
	)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, task.ErrTaskNotFound
		}

		return nil, fmt.Errorf("error occurred while scanning query: %w", err)
	}

	return &taskCopy, nil
}
