package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Rate Limiter Pattern
// Implement a rate-limited task execution system that controls how frequently tasks are initiated,
// ensuring no more than a specified number of requests per second (RPS).

// Requirements:
// 1. Function Signature: RunRateLimitedTasks(ctx context.Context, totalTasks int, rateLimitRPS float64)
//    - Execute totalTasks while respecting the rate limit
//    - rateLimitRPS: maximum requests allowed per second

// 2. Rate Limiting Mechanism: Use time.Ticker to control task initiation rate
//    - Tasks must be initiated at intervals to maintain the RPS limit
//    - Calculate interval: 1.0 / rateLimitRPS seconds between task starts
//    - Example: 2 RPS = start a task every 0.5 seconds

// 3. Concurrency: Combine rate limiting with a worker pool (fixed size: 5 workers)
//    - Workers execute tasks as they arrive from the rate-limited producer
//    - Demonstrates that rate limiting controls throughput, not just worker count

// 4. Task Simulation:
//    - SimulateAPICall prints task ID and timestamp
//    - Verify task start times are properly spaced

// 5. Verification:
//    - 10 tasks at 1 RPS should take ~10 seconds
//    - 20 tasks at 5 RPS should take ~4 seconds
//    - Duration proves rate limit is enforced

// 6. Context Cancellation: Respect ctx.Done() to stop all workers and pending tasks

func SimulateAPICall(ctx context.Context, taskID int, startTime time.Time) {
	// check context before actual call
	if err := ctx.Err(); err != nil {
		return
	}
	fmt.Printf("Simulate API call: taskID %d startTime: %s\n", taskID, startTime.Format(time.RFC3339))

}

func apiWorker(ctx context.Context, id int, jobsCh <-chan int, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case j, ok := <-jobsCh:
			if !ok {
				return
			}
			fmt.Printf("worker: %d job: %d being executed\n", id, j)
			SimulateAPICall(ctx, j, time.Now())
		}
	}
}

func RunRateLimitedTasks(ctx context.Context, totalTasks int, rateLimitRPS float64) {
	var wg sync.WaitGroup

	workers := 5
	jobsCh := make(chan int, 100)

	fmt.Println("RunRateLimitedTasks started..")

	// start workers
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go apiWorker(ctx, i, jobsCh, &wg)
	}
	fmt.Println("wait started..")

	// producer
	go func() {
		defer close(jobsCh)
		intervalSeconds := 1.0 / rateLimitRPS
		rate := time.Duration(intervalSeconds * float64(time.Second))
		ticker := time.NewTicker(time.Duration(rate))
		defer ticker.Stop()

		for i := 0; i < totalTasks; i++ {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			select {
			case <-ctx.Done():
				return
			case jobsCh <- i:
			}
		}
	}()

	// wait for workers
	wg.Wait()

}
