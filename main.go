package main

import (
	"context"
	"fmt"
	"time"
)

// Go Concurrency Patterns Examples
// This file demonstrates the four common concurrency patterns implemented in this repository.
// Run this file to see each pattern in action.

func main() {
	fmt.Println("=== Go Concurrency Patterns Demo ===")

	// 1. Worker Pool Pattern
	fmt.Println("1. Worker Pool Pattern")
	fmt.Println("   Processing jobs with a fixed pool of workers...")
	ctx := context.Background()
	jobs := []int{1, 2, 3, 4, 5}
	results, _ := ProcessJobs(ctx, jobs, 3)
	fmt.Printf("   Input: %v\n", jobs)
	fmt.Printf("   Output (squares): %v\n\n", results)

	// 2. Semaphore Pattern
	fmt.Println("2. Semaphore Pattern (Concurrency Limiting)")
	fmt.Println("   Hashing artifacts with max 2 concurrent operations...")
	paths := []string{"file1.txt", "file2.txt", "file3.txt", "file4.txt"}
	hashes, _ := HashArtifacts(ctx, paths, 2)
	fmt.Printf("   Processed %d files\n", len(hashes))
	for path, hash := range hashes {
		fmt.Printf("   %s -> %s...\n", path, hash[:16])
	}
	fmt.Println()

	// 3. Singleflight Pattern (Request Deduplication)
	fmt.Println("3. Singleflight Pattern (Request Deduplication)")
	fmt.Println("   Demonstrating request deduplication for concurrent requests...")

	g := &RequestGroup{}
	key := "expensive-resource"

	// Simulate multiple concurrent requests
	start := time.Now()
	var executionCount int

	expensiveFn := func() (string, error) {
		executionCount++
		time.Sleep(100 * time.Millisecond)
		return "cached-data", nil
	}

	// Launch 5 concurrent requests for the same key
	done := make(chan bool)
	for i := 0; i < 5; i++ {
		go func(id int) {
			result, _ := g.Do(key, expensiveFn)
			fmt.Printf("   Request %d got: %s\n", id, result)
			done <- true
		}(i)
	}

	// Wait for all requests
	for i := 0; i < 5; i++ {
		<-done
	}

	fmt.Printf("   Duration: %v\n", time.Since(start))
	fmt.Printf("   Function executed: %d time(s) (expected: 1)\n\n", executionCount)

	// 4. Rate Limiter Pattern
	fmt.Println("4. Rate Limiter Pattern")
	fmt.Println("   Running 5 tasks at 2 requests per second...")
	start = time.Now()
	RunRateLimitedTasks(ctx, 5, 2.0)
	fmt.Printf("   Completed in: %v (expected: ~2.5s)\n\n", time.Since(start))

	fmt.Println("=== Demo Complete ===")
	fmt.Println("\nRun 'go test -v' to see comprehensive tests for all patterns.")
}
