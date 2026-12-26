package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/database"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/queue"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/services"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/transport"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/worker"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("HTTP server error occured: %v\n", err)
	}
}

func run() error {
	// Handle Sigint and Sigterm for graceful shutdown
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	defer stop()

	// Get env variables
	dns := os.Getenv("DB_URL")

	// Set up database
	databaseCtx, dbCancel := context.WithCancel(context.Background())
	defer dbCancel()

	pgPool, err := database.NewPostgresPool(databaseCtx, dns, nil, nil)
	if err != nil {
		return err
	}

	dbTimeout, TimeoutCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer TimeoutCancel()

	pingErr := pgPool.Ping(dbTimeout)
	if pingErr != nil {
		return pingErr
	}

	fmt.Println("Ping successful")

	rows, err := pgPool.Query(databaseCtx, "SELECT id, status FROM tasks;")
	if err != nil {
		return err
	}

	defer rows.Close()

	for rows.Next() {
		var id string
		var status string

		if err := rows.Scan(&id, &status); err != nil {
			return err
		}

		fmt.Printf("id: %s, status: %s\n", id, status)
	}

	if rows.Err() != nil {
		return err
	}

	return nil

	// Set up handler, router and worker pool
	queue := &queue.InMemoryQueue{}

	service, err := services.NewTaskService(queue)
	if err != nil {
		panic(err)
	}

	handler := transport.NewTaskHandler(service)

	router := transport.NewRouter(handler)

	reg := worker.NewRegistry()

	reg.Register("write_message", func(payload json.RawMessage) error {
		fmt.Println("hello")
		return nil
	})

	pool, err := worker.NewPool(queue, reg, 3, 200*time.Millisecond)
	if err != nil {
		panic(err)
	}

	// Set up graceful shutdown for worker pool
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	workersDone := make(chan struct{})

	go func() {
		defer close(workersDone)

		pool.Run(workerCtx)
	}()

	// Start HTTP server
	server := &http.Server{
		Addr:    ":8080",
		Handler: router,
	}

	serverErr := make(chan error, 1)

	go func() {
		serverErr <- server.ListenAndServe()
	}()

	// Graceful shutdown
	select {
	case <-signalCtx.Done():
		log.Println("Shutdown signal received")
		stop()
	case err := <-serverErr:
		return err
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)

	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Error occured when shutdown the server: %v\n", err)
		server.Close()
	}

	workerCancel()

	select {
	case <-workersDone:
		log.Println("All workers stopped")
	case <-shutdownCtx.Done():
		log.Println("Shutdown timeout exceeded")
	}

	return nil
}
