package main

import (
	"context"
	"sync"
)

// Worker Pool Pattern
// Implement a concurrent job processor using the worker pool pattern to limit the number of
// goroutines processing tasks simultaneously.

// Requirements:
// 1. Function Signature: ProcessJobs(ctx context.Context, jobs []int, workerCount int) ([]int, error)
//    - Process a list of integer jobs (compute their squares)
//    - Use exactly workerCount workers to process jobs concurrently
//    - Return results in the same order as input jobs

// 2. Concurrency Control: Create a fixed number of worker goroutines that process jobs from a channel

// 3. Context Cancellation: Respect context cancellation at all stages (producer, workers, consumer)
//    - Return ctx.Err() if context is cancelled

// 4. Synchronization: Properly coordinate between producer, workers, and consumer to avoid deadlocks
//    - Close channels at the right time
//    - Wait for all workers to complete before closing result channel

type job struct{ i, v int }

func worker(ctx context.Context, jobChn <-chan job, resultChn chan<- job, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case j, ok := <-jobChn:
			if !ok {
				return
			}
			result := job{i: j.i, v: j.v * j.v}
			// cancelabble send
			select {
			case <-ctx.Done():
				return
			case resultChn <- result:
			}
		}
	}
}

func ProcessJobs(ctx context.Context, jobs []int, workerCount int) ([]int, error) {
	var wg sync.WaitGroup

	jobsCh := make(chan job, workerCount)
	resultCh := make(chan job, workerCount)

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go worker(ctx, jobsCh, resultCh, &wg)
	}

	// producer
	go func() {
		defer close(jobsCh)
		for i, val := range jobs {
			select {
			case <-ctx.Done():
				return
			case jobsCh <- job{i: i, v: val}:
			}
		}
	}()

	// wait for goroutines
	go func() {
		wg.Wait()
		close(resultCh)
	}()

	// consumer
	results := make([]int, len(jobs))

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result, ok := <-resultCh:
			if !ok {
				return results, nil
			}
			results[result.i] = result.v
		}
	}
}
