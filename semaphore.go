package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Semaphore Pattern (Concurrency Limiting)
// Implement a concurrent hash computation system that limits the number of simultaneous operations
// using a buffered channel as a semaphore.

// Requirements:
// 1. Function Signature: HashArtifacts(ctx context.Context, paths []string, limit int) (map[string]string, error)
//    - Compute SHA256 hash for each path
//    - Return map[path]hash
//    - Ensure no more than 'limit' hash operations run simultaneously

// 2. Concurrency Control: Use a buffered channel as a semaphore to enforce the concurrency limit
//    - Create exactly 'limit' workers
//    - Workers pull from job channel and push to result channel

// 3. Context Cancellation:
//    - Respect context.Done() at all stages
//    - Return ctx.Err() upon cancellation
//    - Stop all workers and pending jobs immediately

// 4. Simulate I/O Work: Hash computation simulates variable latency (random sleep up to 2 seconds)

type hash struct {
	path string
	val  string
	err  error
}

func hashPath(ctx context.Context, paths string) (string, error) {

	// check context
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// simulate work
	sleepDur := time.Second * time.Duration(rand.Intn(2))
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(sleepDur):
	}

	// check context again after IO finished
	if err := ctx.Err(); err != nil {
		return "", err
	}

	data := []byte(paths)
	hashedPath := sha256.Sum256(data)

	return hex.EncodeToString(hashedPath[:]), nil
}

func hashWorker(ctx context.Context, id int, in <-chan string, out chan<- hash, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case path, ok := <-in:
			if !ok {
				return
			}
			hashVal, err := hashPath(ctx, path)
			result := hash{path: path, val: hashVal, err: err}
			select {
			case <-ctx.Done():
				fmt.Printf("worker: %d context done. Error: %s\n", id, ctx.Err())
				return
			case out <- result:
			}
		}
	}
}

func HashArtifacts(ctx context.Context, paths []string, limit int) (map[string]string, error) {
	var wg sync.WaitGroup

	// key artifact path, value: sha256 hash string
	results := make(map[string]string)

	// buferred channel for hashing tasks
	jobsChn := make(chan string, limit)
	hashChn := make(chan hash, limit)

	// workers
	for i := 0; i < limit; i++ {
		wg.Add(1)
		go hashWorker(ctx, i, jobsChn, hashChn, &wg)
	}

	// producer
	go func() {
		defer close(jobsChn)
		for _, path := range paths {
			select {
			case <-ctx.Done():
				return
			case jobsChn <- path:
			}
		}
	}()

	// wait for goroutines
	go func() {
		wg.Wait()
		close(hashChn)
	}()

	// consumer
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case h, ok := <-hashChn:
			if !ok {
				return results, nil
			}
			results[h.path] = h.val
		}
	}

}
