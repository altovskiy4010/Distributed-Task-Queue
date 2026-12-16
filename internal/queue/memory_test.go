package queue

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	errs "github.com/altovskiy4010/Distributed-Task-Queue/internal/errors"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

func TestEnqueue(t *testing.T) {
	tests := []struct {
		name     string
		taskType string
		payload  json.RawMessage
		wantErr  error
	}{
		{name: "Empty task name", taskType: "", payload: []byte(`{"name":"Vasya"}`), wantErr: errs.EmptyTaskTypeError},
		{name: "Task name that only contains spaces", taskType: "      ", payload: []byte(`{"name":"Vasya"}`), wantErr: errs.EmptyTaskTypeError},
		{name: "Invalid json payload", taskType: "process image", payload: []byte(`{"name":"img.png`), wantErr: errs.InvalidPayloadJSONError},
		{name: "Valid data", taskType: "process image", payload: []byte(`{"width": 1280, "height": 720}`), wantErr: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queue := InMemoryQueue{}
			currentTask, err := queue.Enqueue(tt.taskType, tt.payload)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("unexpected error, wanted: %v, got: %v", tt.wantErr, err)
			}

			if tt.wantErr != nil {
				return
			}

			taskByID, err := queue.GetByID(currentTask.ID)

			if err != nil {
				t.Fatal(err)
			}

			if currentTask.Type != tt.taskType || taskByID.Type != tt.taskType {
				t.Errorf("different task types, first copy have: %s, second: %s, expected: %s", currentTask.Type, taskByID.Type, tt.taskType)
			}

			if currentTask.Status != task.PendingStatus {
				t.Errorf("unexpected task status, wanted: %s, got: %s", task.PendingStatus, currentTask.Status)
			}
		})
	}
}

func TestEnqueueCopiesPayload(t *testing.T) {
	queue := InMemoryQueue{}
	const original = `{"width":1280}`
	payload := json.RawMessage(original)

	enqueued, err := queue.Enqueue("process image", payload)
	if err != nil {
		t.Fatal(err)
	}
	payload[0] = '['

	stored, err := queue.GetByID(enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if string(stored.Payload) != original {
		t.Errorf("stored payload = %q, want %q", stored.Payload, original)
	}
}

func TestDequeue(t *testing.T) {
	tests := []struct {
		name   string
		status task.TaskStatus
	}{
		{name: "empty queue"},
		{name: "only task dequeued twice", status: task.PendingStatus},
		{name: "completed task", status: task.CompletedStatus},
		{name: "failed task", status: task.FailedStatus},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queue := InMemoryQueue{}
			if tt.status != "" {
				queue.tasks = []*task.Task{{ID: "only", Status: tt.status}}
			}
			if tt.status == task.PendingStatus {
				got, err := queue.Dequeue()
				if err != nil {
					t.Fatal(err)
				}
				if got.ID != "only" || got.Status != task.RunningStatus || got.StartedAt == nil {
					t.Fatalf("unexpected dequeued task: %+v", got)
				}
			}

			if _, err := queue.Dequeue(); !errors.Is(err, errs.EmptyQueueError) {
				t.Errorf("Dequeue() error = %v, want %v", err, errs.EmptyQueueError)
			}
		})
	}
}

func TestDequeueFIFO(t *testing.T) {
	queue := InMemoryQueue{}
	var ids []string
	for _, taskType := range []string{"first", "second", "third"} {
		enqueued, err := queue.Enqueue(taskType, json.RawMessage(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, enqueued.ID)
	}

	for i, wantID := range ids {
		got, err := queue.Dequeue()
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != wantID {
			t.Errorf("Dequeue() #%d returned ID %q, want %q", i+1, got.ID, wantID)
		}
	}
}

func TestComplete(t *testing.T) {
	queue := InMemoryQueue{tasks: []*task.Task{{ID: "running", Status: task.RunningStatus}}}

	if err := queue.Complete("running"); err != nil {
		t.Fatal(err)
	}
	if err := queue.Complete("running"); !errors.Is(err, errs.InvalidStateTransitionError) {
		t.Errorf("second Complete() error = %v, want %v", err, errs.InvalidStateTransitionError)
	}

	stored, err := queue.GetByID("running")
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != task.CompletedStatus || stored.FinishedAt == nil {
		t.Errorf("unexpected completed task: %+v", stored)
	}
}

func TestGetByID(t *testing.T) {
	queue := InMemoryQueue{tasks: []*task.Task{{ID: "existing", Type: "report", Payload: json.RawMessage(`{}`)}}}

	t.Run("missing ID", func(t *testing.T) {
		if _, err := queue.GetByID("missing"); !errors.Is(err, errs.InvalidTaskIDError) {
			t.Errorf("GetByID() error = %v, want %v", err, errs.InvalidTaskIDError)
		}
	})

	t.Run("returned task is a copy", func(t *testing.T) {
		got, err := queue.GetByID("existing")
		if err != nil {
			t.Fatal(err)
		}
		got.Type = "changed"
		got.Payload[0] = '['

		stored, err := queue.GetByID("existing")
		if err != nil {
			t.Fatal(err)
		}
		if stored.Type != "report" || string(stored.Payload) != "{}" {
			t.Errorf("stored task changed: type = %q, payload = %q", stored.Type, stored.Payload)
		}
	})
}

func TestFail(t *testing.T) {
	tests := []struct {
		name    string
		status  task.TaskStatus
		wantErr error
	}{
		{name: "running task", status: task.RunningStatus},
		{name: "pending task", status: task.PendingStatus, wantErr: errs.InvalidStateTransitionError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queue := InMemoryQueue{tasks: []*task.Task{{ID: "task", Status: tt.status}}}
			const description = "worker failed"

			if err := queue.Fail("task", description); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Fail() error = %v, want %v", err, tt.wantErr)
			}
			stored, err := queue.GetByID("task")
			if err != nil {
				t.Fatal(err)
			}
			if tt.wantErr != nil {
				if stored.Status != tt.status || stored.Error != "" || stored.FinishedAt != nil {
					t.Errorf("task changed after rejected Fail(): %+v", stored)
				}
				return
			}
			if stored.Status != task.FailedStatus || stored.FinishedAt == nil {
				t.Errorf("unexpected failed task: %+v", stored)
			}
			if stored.Error != description {
				t.Errorf("stored error = %q, want %q", stored.Error, description)
			}
		})
	}
}

func TestConcurrentDequeue(t *testing.T) {
	q := &InMemoryQueue{}

	const workersCount = 10
	const tasksPerWorker = 10
	const tasksCount = workersCount * tasksPerWorker
	enqueuedIDs := make(map[string]struct{}, tasksCount)

	for i := 0; i < tasksCount; i++ {
		enqueued, err := q.Enqueue(fmt.Sprintf("task type: %d", i+1), json.RawMessage(fmt.Sprintf(`{"payload": %d}`, i+1)))
		if err != nil {
			t.Fatal(err)
		}
		enqueuedIDs[enqueued.ID] = struct{}{}
	}

	var wg sync.WaitGroup
	dequeuedIDs := make(chan string, tasksCount)

	for range workersCount {
		wg.Go(func() {
			for range tasksPerWorker {
				currentTask, err := q.Dequeue()
				if err != nil {
					t.Error(err)
					return
				}
				dequeuedIDs <- currentTask.ID

				if err = q.Complete(currentTask.ID); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}

	wg.Wait()
	close(dequeuedIDs)

	for id := range dequeuedIDs {
		if _, exists := enqueuedIDs[id]; !exists {
			t.Errorf("Dequeue() returned an unknown or duplicate task ID %q", id)
			continue
		}
		delete(enqueuedIDs, id)
	}
	if len(enqueuedIDs) != 0 {
		t.Errorf("%d enqueued tasks were not dequeued", len(enqueuedIDs))
	}

	completedTasks := 0

	for _, currentTask := range q.tasks {
		if currentTask.Status == task.CompletedStatus {
			completedTasks++
		}
	}

	if completedTasks != tasksCount {
		t.Errorf("completed %d tasks, want %d", completedTasks, tasksCount)
	}
}

func TestConcurrentEnqueue(t *testing.T) {
	q := &InMemoryQueue{}

	var wg sync.WaitGroup

	const tasksForOneWorker = 100

	const workersCount = 10
	const totalTasksAmount = workersCount * tasksForOneWorker
	ids := make(chan string, totalTasksAmount)

	for i := 0; i < workersCount; i++ {
		wg.Go(func() {
			for j := 0; j < tasksForOneWorker; j++ {
				currentTask, err := q.Enqueue(fmt.Sprintf("%d", j*100+i), json.RawMessage(fmt.Sprintf(`{"payload": %d}`, j*100+i)))
				if err != nil {
					t.Error(err)
					return
				}
				ids <- currentTask.ID
			}
		})
	}

	wg.Wait()

	close(ids)

	enqueuedIDs := make(map[string]struct{}, totalTasksAmount)
	for id := range ids {
		if _, exists := enqueuedIDs[id]; exists {
			t.Errorf("Enqueue() returned duplicate task ID %q", id)
		}
		enqueuedIDs[id] = struct{}{}
	}
	if len(enqueuedIDs) != totalTasksAmount {
		t.Fatalf("Enqueue() returned %d unique task IDs, want %d", len(enqueuedIDs), totalTasksAmount)
	}

	for i := 0; i < totalTasksAmount; i++ {
		currentTask, err := q.Dequeue()
		if err != nil {
			t.Fatalf("Dequeue() after %d of %d tasks: %v", i, totalTasksAmount, err)
		}

		if _, exists := enqueuedIDs[currentTask.ID]; !exists {
			t.Fatalf("Dequeue() returned an unknown or duplicate task ID %q", currentTask.ID)
		}
		delete(enqueuedIDs, currentTask.ID)
	}
}

func TestConcurrentReadWrite(t *testing.T) {
	q := &InMemoryQueue{}
	const taskType = "report"
	const payload = `{"page":1}`
	const attempts = 100

	initial, err := q.Enqueue(taskType, json.RawMessage(payload))
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			<-start
			for range attempts {
				stored, err := q.GetByID(initial.ID)
				if err != nil {
					t.Errorf("GetByID(): %v", err)
					return
				}
				if stored.ID != initial.ID || stored.Type != taskType || string(stored.Payload) != payload {
					t.Errorf("unexpected task: %+v", stored)
					return
				}
			}
		})
	}

	wg.Go(func() {
		<-start
		running, err := q.Dequeue()
		if err != nil {
			t.Errorf("Dequeue(): %v", err)
			return
		}
		if err := q.Complete(running.ID); err != nil {
			t.Errorf("Complete(): %v", err)
			return
		}

		for range attempts {
			if _, err := q.Enqueue("email", json.RawMessage(`{"to":"anna@example.com"}`)); err != nil {
				t.Errorf("Enqueue(): %v", err)
				return
			}
		}
	})

	close(start)
	wg.Wait()

	stored, err := q.GetByID(initial.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != task.CompletedStatus {
		t.Errorf("task status = %q, want %q", stored.Status, task.CompletedStatus)
	}
}
