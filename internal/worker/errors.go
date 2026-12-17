package worker

import "errors"

var (
	ErrNilHandler          = errors.New("unexpected nil handler")
	ErrHandlerAlreadyExist = errors.New("handler with this task type already exist")
	ErrHandlerDoesntExist  = errors.New("handler does not exist")
)
