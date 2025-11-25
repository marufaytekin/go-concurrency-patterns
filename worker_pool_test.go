package main

import (
	"context"
	"testing"
)

func TestProcessJobs(t *testing.T) {
	tests := []struct {
		name        string
		jobs        []int
		workerCount int
		expected    []int
	}{
		{
			name:        "basic squares",
			jobs:        []int{1, 2, 3, 4, 5},
			workerCount: 2,
			expected:    []int{1, 4, 9, 16, 25},
		},
		{
			name:        "single job",
			jobs:        []int{10},
			workerCount: 1,
			expected:    []int{100},
		},
		{
			name:        "empty jobs",
			jobs:        []int{},
			workerCount: 3,
			expected:    []int{},
		},
		{
			name:        "more workers than jobs",
			jobs:        []int{2, 3},
			workerCount: 5,
			expected:    []int{4, 9},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			results, err := ProcessJobs(ctx, tt.jobs, tt.workerCount)

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(results) != len(tt.expected) {
				t.Fatalf("expected %d results, got %d", len(tt.expected), len(results))
			}

			for i, expected := range tt.expected {
				if results[i] != expected {
					t.Errorf("result[%d] = %d, expected %d", i, results[i], expected)
				}
			}
		})
	}
}

func TestProcessJobsWithCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel immediately to test cancellation handling
	cancel()

	jobs := []int{1, 2, 3, 4, 5}

	_, err := ProcessJobs(ctx, jobs, 2)

	if err == nil {
		t.Error("expected context cancellation error, got nil")
	}

	if err != context.Canceled {
		t.Errorf("expected context.Canceled, got %v", err)
	}
}
