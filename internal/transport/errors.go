package transport

import "errors"

var (
	ErrInvalidIdParam                       = errors.New("invalid url parameter value")
	ErrRequestBodyContainsMoreThenOneObject = errors.New("requested body must contain only one JSON object")
)
