package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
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

// The readyRound body itself (TASK-24.4): a server that is not there
// must fail loudly, never report success and never hang the job. No
// server is needed — the client dials a closed port, and the Put waits
// out the 10s round timeout before failing (~10s measured locally and
// in CI, not fast); the parent context plus `go test -timeout` bound
// the case from the outside on top of that round timeout.
func TestReadyRoundNoServerFailsLoud(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:1"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("client construction should succeed, got %v", err)
	}
	t.Cleanup(func() { client.Close() })
	if err := readyRound(ctx, client, "/rine-e2e/readiness-probe"); err == nil {
		t.Fatal("readyRound against a closed port should fail, never succeed")
	}
}

// A parent that is already done must fail the round immediately: the
// 10s round timeout must not turn a cancelled caller into a 10s wait.
// The elapsed bound pins the fail-fast: a round that ignores the
// cancelled parent burns the full 10s timeout (like the closed-port
// round above), so anything near 10s is a regression, not a flake.
func TestReadyRoundCancelledParentFailsFast(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:1"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("client construction should succeed, got %v", err)
	}
	t.Cleanup(func() { client.Close() })
	cancel()
	start := time.Now()
	if err := readyRound(ctx, client, "/rine-e2e/readiness-probe"); err == nil {
		t.Fatal("readyRound with a cancelled parent should fail, never succeed")
	}
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Fatalf("readyRound with a cancelled parent took %v, want well under the 10s round timeout", elapsed)
	}
}
