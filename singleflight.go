package main

import "sync"

// Singleflight Pattern (Request Deduplication)
// Implement request deduplication to prevent redundant work when multiple goroutines request
// the same resource simultaneously. Only one execution should occur, with all callers receiving
// the same result.

// Requirements:
// 1. Struct: RequestGroup - manages in-flight requests by key

// 2. Method Signature: func (g *RequestGroup) Do(key string, fn func() (string, error)) (string, error)
//    - key: Unique identifier for the request (e.g., cache key, resource ID)
//    - fn: Expensive operation to execute (runs once per key)
//    - Returns: Result from fn, shared among all concurrent callers for the same key

// 3. Deduplication Logic:
//    - First caller for a key: executes fn and stores the result
//    - Subsequent callers for same key: wait for first caller to finish, receive same result
//    - No duplicate execution of fn for the same key while in-flight

// 4. Thread Safety: Use sync.Mutex and sync.WaitGroup from standard library only
//    - Protect shared state (request map) with mutex
//    - Coordinate waiting callers with WaitGroup

// 5. Cleanup: Remove key from map after execution completes
//    - Allows future requests for same key to execute fresh
//    - Prevents unbounded memory growth

// 6. Constraint: Do NOT use golang.org/x/sync/singleflight - implement from scratch

type Request struct {
	wg  sync.WaitGroup
	val string
	err error
}

type RequestGroup struct {
	mu       sync.Mutex
	requests map[string]*Request
}

func (g *RequestGroup) Do(key string, fn func() (string, error)) (string, error) {
	g.mu.Lock()
	if g.requests == nil {
		g.requests = make(map[string]*Request)
	}

	if req, ok := g.requests[key]; ok {
		g.mu.Unlock()
		req.wg.Wait()
		return req.val, req.err
	}
	req := new(Request)
	req.wg.Add(1)
	g.requests[key] = req
	g.mu.Unlock()

	// execute outside function
	defer req.wg.Done()
	req.val, req.err = fn()

	// delete request
	g.mu.Lock()
	delete(g.requests, key)
	g.mu.Unlock()

	return req.val, req.err

}
