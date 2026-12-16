package worker

import (
	"encoding/json"
	"errors"
	"testing"

	errs "github.com/altovskiy4010/Distributed-Task-Queue/internal/errors"
)

func TestRegister(t *testing.T) {
	handlerErr := errors.New("original handler called")
	handler := func(json.RawMessage) error { return handlerErr }
	replacement := func(json.RawMessage) error { return nil }

	tests := []struct {
		name        string
		taskType    string
		handler     Handler
		preRegister bool
		wantErr     error
	}{
		{name: "Valid data", taskType: "sendEmail", handler: handler},
		{name: "Empty task type", handler: handler, wantErr: errs.EmptyTaskTypeError},
		{name: "Whitespace-only task type", taskType: " \t\n", handler: handler, wantErr: errs.EmptyTaskTypeError},
		{name: "Nil handler", taskType: "sendEmail", wantErr: errs.NilPointerErr},
		{name: "Duplicate task type", taskType: "sendEmail", handler: replacement, preRegister: true, wantErr: errs.HandlerAlreadyExistErr},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			registry := NewRegistry()
			if tt.preRegister {
				if err := registry.Register(tt.taskType, handler); err != nil {
					t.Fatalf("initial Register(%q): %v", tt.taskType, err)
				}
			}

			if err := registry.Register(tt.taskType, tt.handler); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Register(%q) error = %v, want %v", tt.taskType, err, tt.wantErr)
			}

			if tt.wantErr != nil && !tt.preRegister {
				if _, err := registry.Get(tt.taskType); !errors.Is(err, errs.HandlerDoesntExistErr) {
					t.Fatalf("Get(%q) error = %v, want %v", tt.taskType, err, errs.HandlerDoesntExistErr)
				}
				return
			}

			got, err := registry.Get(tt.taskType)
			if err != nil || got == nil {
				t.Fatalf("Get(%q): want a non-nil handler, got error %v", tt.taskType, err)
			}
			if err := got(json.RawMessage(`{"email":"example@123.com"}`)); !errors.Is(err, handlerErr) {
				t.Errorf("registered handler returned %v, want %v", err, handlerErr)
			}
		})
	}
}

func TestRegisterGet(t *testing.T) {
	registry := NewRegistry()
	emailResult := errors.New("email handler called")
	reportResult := errors.New("report handler called")

	if err := registry.Register("sendEmail", func(json.RawMessage) error { return emailResult }); err != nil {
		t.Fatal(err)
	}
	if err := registry.Register("createReport", func(json.RawMessage) error { return reportResult }); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		taskType   string
		wantResult error
	}{
		{taskType: "sendEmail", wantResult: emailResult},
		{taskType: "createReport", wantResult: reportResult},
	}

	for _, tt := range tests {
		t.Run(tt.taskType, func(t *testing.T) {
			handler, err := registry.Get(tt.taskType)
			if err != nil || handler == nil {
				t.Fatalf("Get(%q): want a non-nil handler, got error %v", tt.taskType, err)
			}
			if err := handler(json.RawMessage(`{}`)); !errors.Is(err, tt.wantResult) {
				t.Errorf("handler returned %v, want %v", err, tt.wantResult)
			}
		})
	}

	handler, err := registry.Get("unknown")
	if handler != nil || !errors.Is(err, errs.HandlerDoesntExistErr) {
		t.Errorf("Get(%q): want a nil handler and %v, got error %v", "unknown", errs.HandlerDoesntExistErr, err)
	}
}
