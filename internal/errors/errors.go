package errs

import "errors"

var (
	EmptyQueueError             error = errors.New("queue is empty")
	UnexistingTaskError         error = errors.New("task does not exist")
	InvalidStateTransitionError error = errors.New("can not execute state transition")
	EmptyTaskTypeError          error = errors.New("task type is empty")
	InvalidPayloadJSONError     error = errors.New("invalid payload JSON")
	InvalidTaskIDError          error = errors.New("invalid task id")
)
