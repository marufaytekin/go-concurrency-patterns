package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRequestGroup(t *testing.T) {
	g := &RequestGroup{}

	key := "model-weights-v1"
	concurrentCallers := 10

	// Atomic counter to track how many times the "expensive" function actually runs
	var actualExecutions int32

	// The "Expensive" function
	// It sleeps to ensure all goroutines have time to call Do() before the first one finishes.
	expensiveFn := func() (string, error) {
		fmt.Println("  [DB] Fetching data from database (Expensive Operation)...")
		atomic.AddInt32(&actualExecutions, 1)
		time.Sleep(500 * time.Millisecond) // Simulate network latency
		return "100GB_DATA", nil
	}

	var wg sync.WaitGroup
	wg.Add(concurrentCallers)

	fmt.Printf("--- Starting %d concurrent requests ---\n", concurrentCallers)
	start := time.Now()

	// Launch the thundering herd
	for i := 0; i < concurrentCallers; i++ {
		go func(id int) {
			defer wg.Done()
			val, err := g.Do(key, expensiveFn)
			if err != nil {
				fmt.Printf("Goroutine %d error: %v\n", id, err)
			} else if val != "100GB_DATA" {
				fmt.Printf("Goroutine %d got WRONG data: %s\n", id, val)
			} else {
				// Uncomment if you want to see every success line
				// fmt.Printf("Goroutine %d got correct data\n", id)
			}
		}(i)
	}

	wg.Wait()
	duration := time.Since(start)

	fmt.Println("--- All requests finished ---")
	fmt.Printf("Total Duration: %v\n", duration)
	fmt.Printf("Actual Function Executions: %d\n", actualExecutions)

	// Validation
	if actualExecutions == 1 {
		fmt.Println("✅ PASS: Function executed exactly once.")
	} else {
		t.Errorf("FAIL: Function executed %d times (expected 1)", actualExecutions)
	}

	// --- Phase 2: Verify Cleanup ---
	// If we call it again later, it should run again (not cache forever).
	fmt.Println("\n--- Phase 2: New Request (After Cleanup) ---")
	val, _ := g.Do(key, expensiveFn)
	if actualExecutions == 2 && val == "100GB_DATA" {
		fmt.Println("✅ PASS: State cleared, new request executed successfully.")
	} else {
		t.Errorf("FAIL: Cleanup logic failed. Function did not re-run. Executions: %d", actualExecutions)
	}
}
