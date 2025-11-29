# Go Concurrency Patterns

Common concurrency patterns in Go with practical implementations and tests.

## Patterns

- **Worker Pool** - Process jobs concurrently with a fixed pool of workers
- **Semaphore** - Limit concurrent operations using buffered channels
- **Singleflight** - Deduplicate concurrent requests for the same resource
- **Rate Limiter** - Control task execution rate (requests per second)

## Usage

```bash
# Run demo
go run .

# Run tests
go test -v
```

## Requirements

- Go 1.23.3+
