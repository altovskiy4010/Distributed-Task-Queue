package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	errs "github.com/altovskiy4010/Distributed-Task-Queue/internal/errors"
	"github.com/altovskiy4010/Distributed-Task-Queue/internal/queue"
)

type Pool struct {
	queue        *queue.InMemoryQueue
	registry     *Registry
	workerCount  int
	pollInterval time.Duration
}

func NewPool(q *queue.InMemoryQueue, registry *Registry, workersCount int, pollInterval time.Duration) (*Pool, error) {
	if q == nil {
		return nil, fmt.Errorf("nil queue pointer: %w", errs.NilPointerErr)
	}

	if registry == nil {
		return nil, fmt.Errorf("nil registry pointer: %w", errs.NilPointerErr)
	}

	if workersCount < 1 {
		return nil, errs.InvalidWorkersCountErr
	}

	if pollInterval <= 0 {
		return nil, errs.InvalidPollIntervalErr
	}

	return &Pool{
		queue:        q,
		registry:     registry,
		workerCount:  workersCount,
		pollInterval: pollInterval,
	}, nil

}

func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup

	for i := 0; i < p.workerCount; i++ {
		wg.Go(func() {
			p.worker(ctx, i+1)
		})
	}

	wg.Wait()
}

func (p *Pool) worker(ctx context.Context, id int) {
	timer := time.NewTimer(0 * time.Millisecond)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-timer.C:
			if ctx.Err() != nil {
				return
			}

			task, err := p.queue.Dequeue()

			if err != nil {

				if !errors.Is(err, errs.EmptyQueueError) {
					log.Printf("unknown error in worker %d, while trying to dequeue task: %v\n", id, err)
					return
				}

				timer.Reset(p.pollInterval)
				continue
			}

			timer.Reset(0 * time.Millisecond)

			handler, err := p.registry.Get(task.Type)

			if err != nil {

				if errors.Is(err, errs.HandlerDoesntExistErr) {

					if setStatusErr := p.queue.Fail(task.ID, err.Error()); setStatusErr != nil {
						log.Printf("error in changing task status to fail: %v", setStatusErr)
					}

					continue
				}

				log.Printf("unknown error in worker %d, while trying to get handler: %v\n", id, err)
				return
			}

			if err := handler(task.Payload); err != nil {
				setStatusErr := p.queue.Fail(task.ID, err.Error())

				if setStatusErr != nil {
					log.Printf("error in changing task status to fail: %v", setStatusErr)
				}

				continue
			}

			if err := p.queue.Complete(task.ID); err != nil {
				log.Printf("error in changing task status to complete: %v\n", err)
			}
		}
	}
}
