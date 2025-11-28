package main

import (
	"context"
	"testing"
	"time"
)

func TestRunRateLimitedTasks(t *testing.T) {
	tests := []struct {
		name            string
		totalTasks      int
		rateLimitRPS    float64
		expectedMinTime time.Duration
		expectedMaxTime time.Duration
	}{
		{
			name:            "10 tasks at 2 RPS",
			totalTasks:      10,
			rateLimitRPS:    2.0,
			expectedMinTime: 4 * time.Second, // 10 tasks / 2 RPS = 5 seconds minimum
			expectedMaxTime: 7 * time.Second, // Allow some overhead
		},
		{
			name:            "5 tasks at 1 RPS",
			totalTasks:      5,
			rateLimitRPS:    1.0,
			expectedMinTime: 4 * time.Second, // 5 tasks / 1 RPS = 5 seconds minimum
			expectedMaxTime: 7 * time.Second,
		},
		{
			name:            "20 tasks at 5 RPS",
			totalTasks:      20,
			rateLimitRPS:    5.0,
			expectedMinTime: 3 * time.Second, // 20 tasks / 5 RPS = 4 seconds minimum
			expectedMaxTime: 6 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			start := time.Now()
			RunRateLimitedTasks(ctx, tt.totalTasks, tt.rateLimitRPS)
			duration := time.Since(start)

			t.Logf("Total duration: %v", duration)

			if duration < tt.expectedMinTime {
				t.Errorf("Tasks completed too quickly: %v (expected at least %v)", duration, tt.expectedMinTime)
			}

			if duration > tt.expectedMaxTime {
				t.Errorf("Tasks took too long: %v (expected at most %v)", duration, tt.expectedMaxTime)
			}
		})
	}
}

func TestRunRateLimitedTasksWithCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	RunRateLimitedTasks(ctx, 100, 1.0) // Would take ~100 seconds without cancellation
	duration := time.Since(start)

	t.Logf("Duration with cancellation: %v", duration)

	if duration > 3*time.Second {
		t.Errorf("Context cancellation did not stop tasks in time: %v", duration)
	}

	if duration < 1*time.Second {
		t.Error("Tasks stopped too early, context timeout not respected")
	}
}
