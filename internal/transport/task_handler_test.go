package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

type createTaskStub struct {
	TaskService
	create func(context.Context, string, json.RawMessage) (*task.Task, error)
}

func (s createTaskStub) CreateTask(ctx context.Context, taskType string, payload json.RawMessage) (*task.Task, error) {
	return s.create(ctx, taskType, payload)
}

func TestCreateTaskReturnsCreatedTask(t *testing.T) {
	const payload = `{"message":"hello"}`
	handler := NewTaskHandler(createTaskStub{create: func(_ context.Context, taskType string, body json.RawMessage) (*task.Task, error) {
		if taskType != "write_message" || string(body) != payload {
			t.Fatalf("CreateTask received type %q and payload %s", taskType, body)
		}
		return &task.Task{ID: "task-1", Type: taskType, Payload: body, Status: task.PendingStatus}, nil
	}})
	router := NewRouter(handler)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/tasks", strings.NewReader(`{"type":"write_message","payload":`+payload+`}`))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()

	router.ServeHTTP(res, req)

	if res.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201, body = %s", res.Code, res.Body)
	}
	if got := res.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	var response TaskResponse
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.ID != "task-1" || response.Type != "write_message" || response.Status != task.PendingStatus || string(response.Payload) != payload {
		t.Fatalf("unexpected task response: %s", res.Body)
	}
}

func TestCreateTaskRejectsMultipleJSONObjects(t *testing.T) {
	handler := NewTaskHandler(createTaskStub{create: func(context.Context, string, json.RawMessage) (*task.Task, error) {
		t.Fatal("CreateTask called with an invalid request body")
		return nil, nil
	}})
	router := NewRouter(handler)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/tasks", strings.NewReader(`{"type":"write_message","payload":{}} {}`))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()

	router.ServeHTTP(res, req)

	if res.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400, body = %s", res.Code, res.Body)
	}
	var response HTTPError
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if want := "requested body must contain only one JSON object"; response.Message != want {
		t.Errorf("error = %q, want %q", response.Message, want)
	}
}

func TestCreateTaskRejectsOversizedTrailingBody(t *testing.T) {
	handler := NewTaskHandler(createTaskStub{create: func(context.Context, string, json.RawMessage) (*task.Task, error) {
		t.Fatal("CreateTask called with an oversized request body")
		return nil, nil
	}})
	router := NewRouter(handler)

	body := `{"type":"write_message","payload":{}}` + strings.Repeat(" ", 1<<20)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/tasks", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	// Simulate a body whose size is only discovered while reading it.
	req.ContentLength = -1
	res := httptest.NewRecorder()

	router.ServeHTTP(res, req)

	if res.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413, body = %s", res.Code, res.Body)
	}
}
