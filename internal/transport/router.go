package transport

import (
	"time"

	"github.com/go-chi/chi/v5"
	chi_middleware "github.com/go-chi/chi/v5/middleware"
)

func NewRouter(handler *TaskHandler) *chi.Mux {
	router := chi.NewRouter()

	router.Use(
		chi_middleware.RequestID,
		chi_middleware.Logger,
		chi_middleware.Recoverer,
		chi_middleware.Timeout(3*time.Second),
		chi_middleware.RequestSize(1<<20),
		chi_middleware.Heartbeat("/ping"),
	)

	router.Route("/api/v1", func(r chi.Router) {
		r.Use(chi_middleware.AllowContentType("application/json"))

		r.Get("/tasks/{id}", handler.GetTask)
		r.Post("/tasks", handler.CreateTask)
	})

	return router
}
