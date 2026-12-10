package queue

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	errs "github.com/altovskiy4010/Distributed-Task-Queue/internal/errors"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

func TestInMemoryQueueEnqueue(t *testing.T) {
	tests := []struct {
		name     string
		existing InMemoryQueue
		taskType string
		payload  json.RawMessage
	}{
		{name: "empty queue", taskType: "email", payload: json.RawMessage(`{"to":"test@example.com"}`)},
		{name: "nonempty queue", existing: InMemoryQueue{&task.Task{ID: "existing"}}, taskType: "report", payload: json.RawMessage(`{"month":6}`)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := slices.Clone(tt.existing)
			if err := q.Enqueue(tt.taskType, tt.payload); err != nil {
				t.Fatalf("Enqueue() error = %v", err)
			}
			if len(q) != len(tt.existing)+1 {
				t.Fatalf("queue length = %d, want %d", len(q), len(tt.existing)+1)
			}
			if !slices.Equal(q[:len(tt.existing)], tt.existing) {
				t.Fatal("Enqueue() changed the existing queue entries")
			}
			got := q[len(q)-1]
			if got == nil || got.ID == "" || got.Type != tt.taskType ||
				!slices.Equal(got.Payload, tt.payload) || got.Status != task.PendingStatus ||
				got.CreatedAt.IsZero() || got.StartedAt != nil || got.FinishedAt != nil {
				t.Errorf("unexpected enqueued task: %+v", got)
			}
		})
	}
}

func TestInMemoryQueueDequeue(t *testing.T) {
	single := &task.Task{ID: "single", Status: task.PendingStatus}
	first := &task.Task{ID: "first", Status: task.PendingStatus}
	second := &task.Task{ID: "second", Status: task.PendingStatus}
	tests := []struct {
		name      string
		queue     InMemoryQueue
		wantTask  *task.Task
		wantQueue InMemoryQueue
		wantErr   error
	}{
		{name: "empty queue", wantErr: errs.EmptyQueueError},
		{
			name:      "starts the only task once",
			queue:     InMemoryQueue{single},
			wantTask:  single,
			wantQueue: InMemoryQueue{single},
		},
		{
			name:      "starts the first task",
			queue:     InMemoryQueue{first, second},
			wantTask:  first,
			wantQueue: InMemoryQueue{second, first},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.queue.Dequeue()
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Dequeue() error = %v, want %v", err, tt.wantErr)
			}
			if got != tt.wantTask {
				t.Fatalf("Dequeue() = %+v, want %+v", got, tt.wantTask)
			}
			if got != nil && (got.Status != task.RunningStatus || got.StartedAt == nil || got.StartedAt.IsZero()) {
				t.Errorf("unexpected dequeued task: %+v", got)
			}
			if !slices.Equal(tt.queue, tt.wantQueue) {
				t.Errorf("queue after Dequeue() = %v (length %d), want %v (length %d)", tt.queue, len(tt.queue), tt.wantQueue, len(tt.wantQueue))
			}
		})
	}
}

func TestInMemoryQueueComplete(t *testing.T) {
	tests := []struct {
		name       string
		status     task.TaskStatus
		wantStatus task.TaskStatus
		wantErr    error
	}{
		{name: "running task", status: task.RunningStatus, wantStatus: task.CompletedStatus},
		{name: "pending task", status: task.PendingStatus, wantStatus: task.PendingStatus, wantErr: errs.InvalidStateTransitionError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry := &task.Task{ID: "task", Status: tt.status}
			q := InMemoryQueue{entry}
			if err := q.Complete(entry.ID); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Complete() error = %v, want %v", err, tt.wantErr)
			}
			if entry.Status != tt.wantStatus {
				t.Errorf("task status = %q, want %q", entry.Status, tt.wantStatus)
			}
			if tt.wantErr == nil {
				if entry.FinishedAt == nil || entry.FinishedAt.IsZero() {
					t.Error("Complete() did not set FinishedAt")
				}
			} else if entry.FinishedAt != nil {
				t.Errorf("FinishedAt = %v, want nil", entry.FinishedAt)
			}
		})
	}
}

func TestInMemoryQueueGetByID(t *testing.T) {
	first := &task.Task{ID: "first"}
	second := &task.Task{ID: "second"}
	tests := []struct {
		name string
		id   string
		want *task.Task
	}{
		{name: "existing ID", id: second.ID, want: second},
		{name: "missing ID", id: "missing"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := InMemoryQueue{first, second}
			got, err := q.GetByID(tt.id)
			if (err != nil) != (tt.want == nil) {
				t.Errorf("GetByID(%q) error = %v, want error %t", tt.id, err, tt.want == nil)
			}
			if got != tt.want {
				t.Errorf("GetByID(%q) = %+v, want %+v", tt.id, got, tt.want)
			}
		})
	}
}

func TestInMemoryQueueFail(t *testing.T) {
	tests := []struct {
		name       string
		status     task.TaskStatus
		wantStatus task.TaskStatus
		wantErr    bool
	}{
		{name: "running task", status: task.RunningStatus, wantStatus: task.FailedStatus},
		{name: "pending task", status: task.PendingStatus, wantStatus: task.PendingStatus, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry := &task.Task{ID: "task", Status: tt.status}
			q := InMemoryQueue{entry}
			if err := q.Fail(entry.ID, "worker failed"); (err != nil) != tt.wantErr {
				t.Fatalf("Fail() error = %v, want error %t", err, tt.wantErr)
			}
			if entry.Status != tt.wantStatus {
				t.Errorf("task status = %q, want %q", entry.Status, tt.wantStatus)
			}
			if !tt.wantErr {
				if entry.FinishedAt == nil || entry.FinishedAt.IsZero() {
					t.Error("Fail() did not set FinishedAt")
				}
			} else if entry.FinishedAt != nil {
				t.Errorf("FinishedAt = %v, want nil", entry.FinishedAt)
			}
		})
	}
}
