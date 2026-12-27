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

	taskCopy, err := q.scanTask(q.db.QueryRow(ctx, queryStr, taskUUID.String(), taskType, payload))

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, task.ErrTaskNotFound
		}

		return nil, fmt.Errorf("error occurred while scanning query: %w", err)
	}

	return taskCopy, nil
}
func (q *PostgresQueue) Dequeue() (*task.Task, bool, error)
func (q *PostgresQueue) GetByID(ctx context.Context, taskID string) (*task.Task, error)
func (q *PostgresQueue) Complete(ctx context.Context, taskID string) error
func (q *PostgresQueue) Fail(ctx context.Context, taskID, errorDescription string) error

func (q *PostgresQueue) scanTask(row pgx.Row) (*task.Task, error) {
	var task task.Task

	err := row.Scan(
		&task.ID,
		&task.Type,
		&task.Payload,
		&task.Status,
		&task.CreatedAt,
		&task.StartedAt,
		&task.FinishedAt,
		&task.Error,
	)

	if err != nil {
		return &task, err
	}

	return &task, nil
}
