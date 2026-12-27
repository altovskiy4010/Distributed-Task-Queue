package task

import "errors"

var (
	ErrEmptyTaskType   = errors.New("task type is empty")
	ErrTaskNotFound    = errors.New("task not found")
	ErrInvalidPayload  = errors.New("invalid payload JSON")
	ErrInvalidTaskUUID = errors.New("task uuid is invalid")
)
