//go:build integration

package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/database"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
	"github.com/google/go-cmp/cmp"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

func setupPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()

	ctxTimeout, cancel := context.WithTimeout(context.Background(), time.Minute)

	defer cancel()

	container, err := postgres.Run(
		ctxTimeout,
		"postgres:17",
		postgres.WithDatabase("task_queue_test"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test123"),
		postgres.BasicWaitStrategies(),
	)

	testcontainers.CleanupContainer(t, container)

	if err != nil {
		t.Fatalf("can't start postgres container: %v", err)
	}

	dns := container.MustConnectionString(t.Context())

	db, err := sql.Open("pgx", dns)

	if err != nil {
		t.Fatalf("can't connect to the test db: %v", err)
	}

	defer db.Close()

	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		db,
		os.DirFS("../../migration"),
	)

	if err != nil {
		t.Fatalf("can't create new goose provider: %v", err)
	}

	_, err = provider.Up(t.Context())

	if err != nil {
		t.Fatalf("can't apply migrations: %v", err)
	}

	pool, err := database.NewPostgresPool(t.Context(), dns, nil, nil)

	if err != nil {
		t.Fatalf("can't create postgres pool: %v", err)
	}

	t.Cleanup(func() { pool.Close() })

	pingCtx, pingStop := context.WithTimeout(t.Context(), 5*time.Second)

	defer pingStop()

	if err := pool.Ping(pingCtx); err != nil {
		t.Fatal(err)
	}

	return pool
}

func resetTasks(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	queryStr := `TRUNCATE TABLE tasks`

	_, err := pool.Exec(t.Context(), queryStr)

	if err != nil {
		t.Fatalf("error occurred while trying to truncate table: %v", err)
	}
}

func TestPostgresQueue(t *testing.T) {
	pool := setupPostgres(t)

	queue := NewPostgresQueue(pool)

	t.Run("Enqueue", func(t *testing.T) {
		resetTasks(t, pool)

		tests := []struct {
			Name      string
			Type      string
			Payload   json.RawMessage
			WantedErr error
		}{
			{
				Name:      "image",
				Type:      "image_processing",
				Payload:   []byte(`{"height":720, "width":1280}`),
				WantedErr: nil,
			},
			{
				Name:      "video",
				Type:      "video_processing",
				Payload:   []byte(`{"height":1080, "width":1920, "fps":30}`),
				WantedErr: nil,
			},
			{
				Name:      "video (invalid json)",
				Type:      "video_compressing",
				Payload:   []byte(`{"wantedResolution":"1280:720"`),
				WantedErr: task.ErrInvalidPayload,
			},
		}

		for _, tt := range tests {
			t.Run(tt.Name, func(t *testing.T) {
				taskCopy, err := queue.Enqueue(t.Context(), tt.Type, tt.Payload)

				if !errors.Is(err, tt.WantedErr) {
					t.Fatalf("wrong error, wanted: %v, got: %v\n", tt.WantedErr, err)
				}

				if tt.WantedErr != nil {
					return
				}

				if taskCopy == nil {
					t.Fatal("Enqueue returned a nil task")
				}
				if id, err := uuid.Parse(taskCopy.ID); err != nil || id == uuid.Nil {
					t.Errorf("Enqueue returned an invalid task ID %q", taskCopy.ID)
				}
				if taskCopy.Status != task.PendingStatus {
					t.Errorf("task status = %q, want %q", taskCopy.Status, task.PendingStatus)
				}
				if taskCopy.CreatedAt.IsZero() {
					t.Error("CreatedAt is zero")
				}
				if taskCopy.StartedAt != nil || taskCopy.FinishedAt != nil {
					t.Errorf("StartedAt = %v, FinishedAt = %v, want both nil", taskCopy.StartedAt, taskCopy.FinishedAt)
				}

				if tt.Type != taskCopy.Type {
					t.Errorf("wrong task type, wanted: %s, got: %v\n", tt.Type, taskCopy.Type)
				}

				var payloadFromQueueCopy, payloadFromTestCopy map[string]any

				if err := json.Unmarshal(taskCopy.Payload, &payloadFromQueueCopy); err != nil {
					t.Fatalf("cant unmarshal task payload from queue: %v", err)
				}
				if err := json.Unmarshal(tt.Payload, &payloadFromTestCopy); err != nil {
					t.Fatalf("can't unmarshal test task payload: %v", err)
				}

				if diff := cmp.Diff(payloadFromTestCopy, payloadFromQueueCopy); diff != "" {
					t.Errorf("JSONs are not equal (-want +got):\n%s", diff)
				}
			})
		}

	})

	const taskID = "019b5d10-0000-7000-8000-000000000001"
	const taskType = "image_processing"
	seedTask := func(t *testing.T, status task.TaskStatus) {
		t.Helper()
		const query = `
			INSERT INTO tasks (id, type, payload, status, started_at)
			VALUES ($1, $2, '{}'::jsonb, $3, CASE WHEN $3 = 'running' THEN NOW() END)
		`
		if _, err := pool.Exec(t.Context(), query, taskID, taskType, status); err != nil {
			t.Fatalf("seed task: %v", err)
		}
	}

	t.Run("GetByID", func(t *testing.T) {
		resetTasks(t, pool)
		seedTask(t, task.PendingStatus)

		tests := []struct {
			Name      string
			ID        string
			WantedErr error
		}{
			{Name: "existing task", ID: taskID},
			{Name: "missing task", ID: "019b5d10-0000-7000-8000-000000000002", WantedErr: task.ErrTaskNotFound},
		}

		for _, tt := range tests {
			t.Run(tt.Name, func(t *testing.T) {
				stored, err := queue.GetByID(t.Context(), tt.ID)
				if !errors.Is(err, tt.WantedErr) {
					t.Fatalf("GetByID error = %v, want %v", err, tt.WantedErr)
				}
				if tt.WantedErr != nil {
					return
				}
				if stored == nil || stored.ID != tt.ID || stored.Type != taskType ||
					string(stored.Payload) != "{}" || stored.Status != task.PendingStatus {
					t.Errorf("unexpected stored task: %+v", stored)
				}
			})
		}
	})

	t.Run("Complete", func(t *testing.T) {
		tests := []struct {
			Name      string
			Status    task.TaskStatus
			WantedErr error
		}{
			{Name: "running task", Status: task.RunningStatus},
			{Name: "pending task", Status: task.PendingStatus, WantedErr: ErrInvalidStateTransition},
		}

		for _, tt := range tests {
			t.Run(tt.Name, func(t *testing.T) {
				resetTasks(t, pool)
				seedTask(t, tt.Status)
				ctx := t.Context()

				if err := queue.Complete(ctx, taskID); !errors.Is(err, tt.WantedErr) {
					t.Fatalf("Complete error = %v, want %v", err, tt.WantedErr)
				}

				stored, err := queue.GetByID(ctx, taskID)
				if err != nil || stored == nil {
					t.Fatalf("GetByID returned (%+v, %v)", stored, err)
				}
				if tt.WantedErr != nil {
					if stored.Status != tt.Status || stored.FinishedAt != nil {
						t.Errorf("task changed after rejected Complete: %+v", stored)
					}
					return
				}
				if stored.Status != task.CompletedStatus || stored.FinishedAt == nil || stored.FinishedAt.IsZero() {
					t.Errorf("unexpected completed task: %+v", stored)
				}
			})
		}
	})

	t.Run("Fail", func(t *testing.T) {
		resetTasks(t, pool)
		seedTask(t, task.RunningStatus)
		ctx := t.Context()
		const description = "image processing failed"

		if err := queue.Fail(ctx, taskID, description); err != nil {
			t.Fatalf("Fail error = %v, want nil", err)
		}

		stored, err := queue.GetByID(ctx, taskID)
		if err != nil || stored == nil {
			t.Fatalf("GetByID returned (%+v, %v)", stored, err)
		}
		if stored.Status != task.FailedStatus || stored.Error != description ||
			stored.FinishedAt == nil || stored.FinishedAt.IsZero() {
			t.Errorf("unexpected failed task: %+v", stored)
		}
	})
}
