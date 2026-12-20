package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/queue"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/services"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/transport"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/worker"
)

func main() {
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

	ctx, cancel := context.WithCancel(context.Background())

	defer cancel()

	go pool.Run(ctx)

	if err := http.ListenAndServe(":8080", router); err != nil {
		panic(err)
	}

}
