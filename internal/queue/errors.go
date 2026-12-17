package queue

import "errors"

var ErrInvalidStateTransition = errors.New("can not execute state transition")
