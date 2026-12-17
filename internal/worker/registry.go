package worker

import (
	"encoding/json"
	"fmt"

	errs "github.com/altovskiy4010/Distributed-Task-Queue/internal/errors"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

type Handler func(payload json.RawMessage) error

type Registry struct {
	handlers map[string]Handler
}

func NewRegistry() *Registry {
	return &Registry{
		handlers: make(map[string]Handler),
	}
}

func (r *Registry) Register(taskType string, handler Handler) error {
	if _, ok := r.handlers[taskType]; ok {
		return errs.HandlerAlreadyExistErr
	}

	if task.IsTaskTypeEmpty(taskType) {
		return errs.EmptyTaskTypeError
	}

	if handler == nil {
		return fmt.Errorf("nil instead of handler function: %w", errs.NilPointerErr)
	}

	r.handlers[taskType] = handler

	return nil
}

func (r *Registry) Get(taskType string) (Handler, error) {
	if handler, ok := r.handlers[taskType]; !ok {
		return nil, errs.HandlerDoesntExistErr
	} else {
		return handler, nil
	}
}
