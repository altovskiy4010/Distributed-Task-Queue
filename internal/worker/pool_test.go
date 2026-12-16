package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	errs "github.com/altovskiy4010/Distributed-Task-Queue/internal/errors"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/queue"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

const poolTestTimeout = 400 * time.Millisecond

func TestPoolExecution(t *testing.T) {
	q := &queue.InMemoryQueue{}
	registry := NewRegistry()
	const payload = `{"email":"anna@example.com"}`
	if err := registry.Register("sendEmail", func(data json.RawMessage) error {
		if string(data) != payload {
			return errors.New("unexpected email payload")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	id := enqueuePoolTask(t, q, "sendEmail", payload)
	startTestPool(t, q, registry, 1)

	waitForTaskStatus(t, q, id, task.CompletedStatus)
}

func TestPoolFailedTask(t *testing.T) {
	q := &queue.InMemoryQueue{}
	registry := NewRegistry()
	const failedPayload = `{"email":"anna@example.com"}`
	handlerErr := errors.New("email service unavailable")
	if err := registry.Register("sendEmail", func(payload json.RawMessage) error {
		if string(payload) == failedPayload {
			return handlerErr
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	failedID := enqueuePoolTask(t, q, "sendEmail", failedPayload)
	successID := enqueuePoolTask(t, q, "sendEmail", `{"email":"boris@example.com"}`)
	startTestPool(t, q, registry, 1)

	stored := waitForTaskStatus(t, q, failedID, task.FailedStatus)
	if stored.Error != handlerErr.Error() {
		t.Errorf("task error = %q, want %q", stored.Error, handlerErr.Error())
	}

	waitForTaskStatus(t, q, successID, task.CompletedStatus)
}

func TestPoolUnknownHandler(t *testing.T) {
	q := &queue.InMemoryQueue{}
	id := enqueuePoolTask(t, q, "sendEmail", `{"email":"anna@example.com"}`)
	startTestPool(t, q, NewRegistry(), 1)

	stored := waitForTaskStatus(t, q, id, task.FailedStatus)
	if stored.Error != errs.HandlerDoesntExistErr.Error() {
		t.Errorf("task error = %q, want %q", stored.Error, errs.HandlerDoesntExistErr)
	}
}

func TestPoolConcurrency(t *testing.T) {
	q := &queue.InMemoryQueue{}
	registry := NewRegistry()
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	testDone := t.Context().Done()
	if err := registry.Register("sendEmail", func(json.RawMessage) error {
		started <- struct{}{}
		select {
		case <-release:
		case <-testDone:
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	first := enqueuePoolTask(t, q, "sendEmail", `{"email":"anna@example.com"}`)
	second := enqueuePoolTask(t, q, "sendEmail", `{"email":"boris@example.com"}`)
	startTestPool(t, q, registry, 2)

	timeout := time.After(poolTestTimeout)
	for range 2 {
		select {
		case <-started:
		case <-timeout:
			t.Fatal("both tasks did not start while the handlers were blocked")
		}
	}
	close(release)

	waitForTaskStatus(t, q, first, task.CompletedStatus)
	waitForTaskStatus(t, q, second, task.CompletedStatus)
}

func TestPoolShutdown(t *testing.T) {
	q := &queue.InMemoryQueue{}
	registry := NewRegistry()
	if err := registry.Register("sendEmail", func(json.RawMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}

	first := enqueuePoolTask(t, q, "sendEmail", `{"email":"anna@example.com"}`)
	stop := startTestPool(t, q, registry, 1)
	waitForTaskStatus(t, q, first, task.CompletedStatus)
	stop()

	second := enqueuePoolTask(t, q, "sendEmail", `{"email":"boris@example.com"}`)
	stored, err := q.GetByID(second)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != task.PendingStatus {
		t.Errorf("task status = %q, want %q", stored.Status, task.PendingStatus)
	}
}

func TestPoolNewTasks(t *testing.T) {
	q := &queue.InMemoryQueue{}
	registry := NewRegistry()
	if err := registry.Register("sendEmail", func(json.RawMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}

	startTestPool(t, q, registry, 1)

	first := enqueuePoolTask(t, q, "sendEmail", `{"email":"anna@example.com"}`)
	waitForTaskStatus(t, q, first, task.CompletedStatus)

	second := enqueuePoolTask(t, q, "sendEmail", `{"email":"boris@example.com"}`)
	waitForTaskStatus(t, q, second, task.CompletedStatus)
}

func enqueuePoolTask(t *testing.T, q *queue.InMemoryQueue, taskType, payload string) string {
	t.Helper()
	enqueued, err := q.Enqueue(taskType, json.RawMessage(payload))
	if err != nil {
		t.Fatalf("Enqueue(%q): %v", taskType, err)
	}
	return enqueued.ID
}

func startTestPool(t *testing.T, q *queue.InMemoryQueue, registry *Registry, workers int) func() {
	t.Helper()
	pool, err := NewPool(q, registry, workers, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	stop := func() {
		t.Helper()
		cancel()
		select {
		case <-done:
		case <-time.After(poolTestTimeout):
			t.Fatal("pool did not stop after cancellation")
		}
	}
	t.Cleanup(stop)
	return stop
}

func waitForTaskStatus(t *testing.T, q *queue.InMemoryQueue, id string, want task.TaskStatus) *task.Task {
	t.Helper()
	deadline := time.Now().Add(poolTestTimeout)
	for {
		stored, err := q.GetByID(id)
		if err != nil {
			t.Fatal(err)
		}
		if stored.Status == want {
			return stored
		}
		if time.Now().After(deadline) {
			t.Fatalf("task status = %q, want %q (task error: %q)", stored.Status, want, stored.Error)
		}
		time.Sleep(time.Millisecond)
	}
}
