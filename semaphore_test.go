package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestHashArtifacts(t *testing.T) {
	tests := []struct {
		name  string
		paths []string
		limit int
	}{
		{
			name:  "single path",
			paths: []string{"file1.txt"},
			limit: 1,
		},
		{
			name:  "multiple paths",
			paths: []string{"file1.txt", "file2.txt", "file3.txt"},
			limit: 2,
		},
		{
			name:  "empty paths",
			paths: []string{},
			limit: 1,
		},
		{
			name:  "limit greater than paths",
			paths: []string{"file1.txt", "file2.txt"},
			limit: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			results, err := HashArtifacts(ctx, tt.paths, tt.limit)

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(results) != len(tt.paths) {
				t.Fatalf("expected %d results, got %d", len(tt.paths), len(results))
			}

			// Verify each path has a hash and it's correct
			for _, path := range tt.paths {
				hash, exists := results[path]
				if !exists {
					t.Errorf("path %s not found in results", path)
					continue
				}

				// Verify it's a valid SHA256 hash
				expectedHash := sha256.Sum256([]byte(path))
				expectedHashStr := hex.EncodeToString(expectedHash[:])

				if hash != expectedHashStr {
					t.Errorf("hash mismatch for %s: got %s, expected %s", path, hash, expectedHashStr)
				}
			}
		})
	}
}

func TestHashArtifactsWithCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel immediately
	cancel()

	paths := []string{"file1.txt", "file2.txt", "file3.txt"}

	_, err := HashArtifacts(ctx, paths, 2)

	if err == nil {
		t.Error("expected context cancellation error, got nil")
	}

	if err != context.Canceled {
		t.Errorf("expected context.Canceled, got %v", err)
	}
}

func TestHashArtifactsConcurrencyLimit(t *testing.T) {
	ctx := context.Background()

	// Test that it completes successfully with concurrency limit
	paths := []string{"file1.txt", "file2.txt", "file3.txt", "file4.txt", "file5.txt"}
	limit := 2

	results, err := HashArtifacts(ctx, paths, limit)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(results) != len(paths) {
		t.Errorf("expected %d results, got %d", len(paths), len(results))
	}
}
