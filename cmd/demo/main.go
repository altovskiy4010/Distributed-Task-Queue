package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/queue"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/services"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/worker"
)

func main() {
	q := &queue.InMemoryQueue{}

	taskService, err := services.NewTaskService(q)

	if err != nil {
		panic(err)
	}

	reg := worker.NewRegistry()

	const taskType = "createReport"
	if err := reg.Register(taskType, func(payload json.RawMessage) error {
		log.Printf("processing report %s", payload)
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	pool, err := worker.NewPool(q, reg, 3, 200*time.Millisecond)
	if err != nil {
		log.Fatal(err)
	}

	tasks := []task.Task{
		{Type: taskType, Payload: json.RawMessage(`{"report":"sales"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"inventory"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"expenses"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"orders"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"returns"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"payments"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"customers"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"shipments"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"suppliers"}`)},
		{Type: taskType, Payload: json.RawMessage(`{"report":"discounts"}`)},
	}

	taskIDs := make([]string, 0, len(tasks))
	for _, pending := range tasks {
		enqueued, err := taskService.CreateTask(pending.Type, pending.Payload)
		if err != nil {
			log.Fatalf("enqueue %s: %v", pending.Type, err)
		}
		taskIDs = append(taskIDs, enqueued.ID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pool.Run(ctx)

	for _, id := range taskIDs {
		stored, err := taskService.GetTask(id)
		if err != nil {
			log.Fatalf("get task %s: %v", id, err)
		}
		if stored.Status != task.CompletedStatus {
			log.Fatalf("task %s: status = %q, want %q (task error: %q)", id, stored.Status, task.CompletedStatus, stored.Error)
		}
	}

	log.Printf("all %d tasks completed", len(tasks))
}
