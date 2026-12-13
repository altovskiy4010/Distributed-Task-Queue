package errs

import "errors"

var (
	EmptyQueueError             = errors.New("queue is empty")
	InvalidStateTransitionError = errors.New("can not execute state transition")
	EmptyTaskTypeError          = errors.New("task type is empty")
	InvalidPayloadJSONError     = errors.New("invalid payload JSON")
	InvalidTaskIDError          = errors.New("invalid task id")
)
