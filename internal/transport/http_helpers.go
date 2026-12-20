package transport

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/task"
)

func HTTPStatusFromError(err error) int {
	switch {
	case errors.Is(err, task.ErrEmptyTaskType), errors.Is(err, task.ErrInvalidPayload), errors.Is(err, ErrInvalidIdParam):
		return http.StatusBadRequest
	case errors.Is(err, task.ErrTaskNotFound):
		return http.StatusNotFound
	default:
		return http.StatusInternalServerError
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
