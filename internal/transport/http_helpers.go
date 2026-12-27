package transport

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

func HTTPStatusFromError(err error) int {
	switch {
	case
		errors.Is(err, task.ErrEmptyTaskType),
		errors.Is(err, task.ErrInvalidPayload),
		errors.Is(err, ErrInvalidIdParam),
		errors.Is(err, task.ErrInvalidTaskUUID):
		return http.StatusBadRequest
	case errors.Is(err, task.ErrTaskNotFound):
		return http.StatusNotFound
	default:
		return http.StatusInternalServerError
	}
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, task.ErrTaskNotFound):
		ErrorJSON(w, http.StatusNotFound, "task not found")

	case errors.Is(err, task.ErrEmptyTaskType):
		ErrorJSON(w, http.StatusBadRequest, "task type is required")

	case errors.Is(err, task.ErrInvalidPayload):
		ErrorJSON(w, http.StatusBadRequest, "invalid payload")

	default:
		log.Printf("internal error: %v", err)
		ErrorJSON(w, http.StatusInternalServerError, "internal server error")
	}
}

func WriteJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)

	err := json.NewEncoder(w).Encode(data)

	if err != nil {
		log.Printf("error occured while writing json")
	}
}

func ErrorJSON(w http.ResponseWriter, code int, message string) {
	WriteJSON(w, code, HTTPError{
		Message: message,
	})
}

func decodeJSON(r *http.Request, dest any) error {
	decoder := json.NewDecoder(r.Body)

	decoder.DisallowUnknownFields()

	err := decoder.Decode(dest)
	if err != nil {
		return err
	}

	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) {
			return err
		}
		return ErrRequestBodyContainsMoreThenOneObject
	}

	return nil
}

func writeDecodeError(w http.ResponseWriter, err error) {
	var MaxBytesError *http.MaxBytesError

	if errors.As(err, &MaxBytesError) {
		ErrorJSON(w, http.StatusRequestEntityTooLarge, "request entity is too large")
		return
	}

	if errors.Is(err, ErrRequestBodyContainsMoreThenOneObject) {
		ErrorJSON(w, http.StatusBadRequest, "requested body must contain only one JSON object")
		return
	}

	ErrorJSON(w, http.StatusBadRequest, "can't decode invalid json")
}
