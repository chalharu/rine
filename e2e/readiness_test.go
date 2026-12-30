package e2e

import (
	"errors"
	"testing"
	"time"
)

// Pure unit tests for the readiness retry driver: no server needed,
// so they run in the no-server unit step next to the overlap-window
// pins. Timeouts bound every case; a stuck driver fails, never hangs.
func TestRetryReadySucceedsFirstTry(t *testing.T) {
	calls := 0
	err := retryReady(8, time.Millisecond, func() error {
		calls++
		return nil
	})
	if err != nil {
		t.Fatalf("first-try success should return nil, got %v", err)
	}
	if calls != 1 {
		t.Fatalf("first-try success should call op once, got %d", calls)
	}
}

func TestRetryReadyRetriesThenSucceeds(t *testing.T) {
	calls := 0
	err := retryReady(8, time.Millisecond, func() error {
		calls++
		if calls < 3 {
			return errors.New("simulated cold-DB DeadlineExceeded")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("eventual success should return nil, got %v", err)
	}
	if calls != 3 {
		t.Fatalf("should succeed on the 3rd call, got %d calls", calls)
	}
}

func TestRetryReadyExhaustionFailsLoud(t *testing.T) {
	calls := 0
	sentinel := errors.New("simulated dead database")
	err := retryReady(3, time.Millisecond, func() error {
		calls++
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("exhaustion should return the last error, got %v", err)
	}
	if calls != 3 {
		t.Fatalf("exhaustion should call op exactly 3 times, got %d", calls)
	}
}

func TestRetryReadyZeroAttemptsFailsFast(t *testing.T) {
	calls := 0
	if err := retryReady(0, time.Millisecond, func() error {
		calls++
		return nil
	}); err == nil {
		t.Fatal("zero attempts should fail, never pass vacuously")
	}
	if calls != 0 {
		t.Fatalf("zero attempts must not call op, got %d calls", calls)
	}
}
