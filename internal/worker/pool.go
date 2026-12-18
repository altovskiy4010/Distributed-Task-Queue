package worker

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"
)

type Pool struct {
	queue        Queue
	registry     *Registry
	workerCount  int
	pollInterval time.Duration
}

func NewPool(q Queue, registry *Registry, workersCount int, pollInterval time.Duration) (*Pool, error) {
	if q == nil {
		return nil, errors.New("pool: queue can not be nil")
	}

	// todo: add better validation, bcs now it will not work for interface with nil dynamic value
	if registry == nil {
		return nil, errors.New("pool: registry can not be nil")
	}

	if workersCount < 1 {
		return nil, errors.New("pool: workers count must be greater than zero")
	}

	if pollInterval < 1 {
		return nil, errors.New("pool: poll interval must be greater than zero")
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

			task, found, err := p.queue.Dequeue()
			if err != nil {
				log.Printf("worker %d: dequeue task: %v", id, err)
				return
			}
			if !found {
				timer.Reset(p.pollInterval)
				continue
			}

			timer.Reset(0 * time.Millisecond)

			handler, err := p.registry.Get(task.Type)

			if err != nil {

				if errors.Is(err, ErrHandlerNotFound) {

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
