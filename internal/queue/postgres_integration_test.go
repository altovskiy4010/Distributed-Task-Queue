package queue

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/database"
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

	db.Close()

	pool, err := database.NewPostgresPool(t.Context(), dns, nil, nil)

	t.Cleanup(func() { pool.Close() })

	if err != nil {
		t.Fatalf("can't create postgres pool: %v", err)
	}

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
