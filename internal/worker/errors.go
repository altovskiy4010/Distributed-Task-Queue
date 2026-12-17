package worker

import "errors"

var (
	ErrNilHandler           = errors.New("unexpected nil handler")
	ErrHandlerAlreadyExists = errors.New("handler with this task type already exist")
	ErrHandlerNotFound      = errors.New("handler does not exist")
)
