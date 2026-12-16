package errs

import "errors"

var (
	EmptyQueueError             = errors.New("queue is empty")
	InvalidStateTransitionError = errors.New("can not execute state transition")
	EmptyTaskTypeError          = errors.New("task type is empty")
	InvalidPayloadJSONError     = errors.New("invalid payload JSON")
	InvalidTaskIDError          = errors.New("invalid task id")
	HandlerAlreadyExistErr      = errors.New("handler with this task type already exist")
	HandlerDoesntExistErr       = errors.New("handler does not exist")
	NilPointerErr               = errors.New("unexpected nil pointer")
	InvalidWorkersCountErr      = errors.New("invalid workers count")
	InvalidPollIntervalErr      = errors.New("poll interval less or equal to zero")
)
