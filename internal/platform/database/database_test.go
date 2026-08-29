package database

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWaitForPingRetriesUntilDatabaseIsReady(t *testing.T) {
	attempts := 0
	err := waitForPing(context.Background(), func(context.Context) error {
		attempts++
		if attempts < 3 {
			return errors.New("database is starting")
		}
		return nil
	}, time.Millisecond, 2*time.Millisecond)

	if err != nil {
		t.Fatalf("waitForPing() error = %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestWaitForPingStopsWhenContextIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	called := false
	err := waitForPing(ctx, func(context.Context) error {
		called = true
		return errors.New("database is unavailable")
	}, time.Millisecond, 2*time.Millisecond)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("waitForPing() error = %v, want context.Canceled", err)
	}
	if called {
		t.Fatal("ping was called after context cancellation")
	}
}
