package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// DB-touching readiness for the Go suites (conformance, extended,
// performance): one put/get/delete round proves the database path
// before the suite runs.
//
// A single Range never warms the write path, and a single attempt of
// any kind flakes when the first connection, schema init, and pool
// warmup exceed one 5s deadline on a slow runner or XE. The retry is
// bounded (attempts rounds, interval sleeps) and fails loudly via
// t.Fatalf on exhaustion, so a stuck database can never hang the job.
func waitReady(t *testing.T, client *clientv3.Client) {
	t.Helper()
	const key = "/rine-e2e/readiness"
	const attempts = 8
	const interval = time.Second
	n := 0
	err := retryReady(attempts, interval, func() error {
		n++
		if err := readyRound(t.Context(), client, key); err != nil {
			t.Logf("readiness DB warmup attempt %d/%d failed: %v", n, attempts, err)
			return err
		}
		t.Logf("readiness DB warmup put/get/del (round %d/%d)", n, attempts)
		return nil
	})
	if err != nil {
		t.Fatalf("readiness DB warmup failed after %d attempts: %v", attempts, err)
	}
}

// One warmup round: write, read back, delete. All three share one
// timeout so a slow round fails as a unit and the next round retries.
func readyRound(parent context.Context, client *clientv3.Client, key string) error {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	const want = "warmup"
	if _, err := client.Put(ctx, key, want); err != nil {
		return err
	}
	resp, err := client.Get(ctx, key)
	if err != nil {
		return err
	}
	if len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != want {
		return errors.New("readiness read-back mismatch")
	}
	if _, err := client.Delete(ctx, key); err != nil {
		return err
	}
	return nil
}

// retryReady runs op until it succeeds or attempts run out, sleeping
// interval between tries. It returns nil on the first success and the
// last error on exhaustion. Attempts below 1 fail fast instead of
// passing vacuously.
func retryReady(attempts int, interval time.Duration, op func() error) error {
	if attempts < 1 {
		return errors.New("retryReady needs at least 1 attempt")
	}
	var err error
	for range attempts {
		if err = op(); err == nil {
			return nil
		}
		time.Sleep(interval)
	}
	return err
}
