package e2e

import (
	"context"
	"testing"
	"time"
)

// The OverwriteRead window must fully overlap by construction: both sides
// start at one barrier and the readers loop until the writers finish, so the
// fast side can never finish early and leave the other side running alone.
// This test pins that property with fake ops (no server needed): slow writes
// versus fast looping reads. It fails on the old fixed-count design (both
// sides run once and whoever finishes first idles) because the reader would
// stop after a single pass instead of covering the writer window.
func TestOverwriteReadWindowOverlap(t *testing.T) {
	budgets := perfBudgets{
		phaseTimeout: 30 * time.Second,
		opTimeout:    5 * time.Second,
	}
	const keys = 50
	writeKeys := make([]string, keys)
	for i := range writeKeys {
		writeKeys[i] = string(rune('a'+i%26)) + string(rune('0'+i/26))
	}
	readKeys := append([]string(nil), writeKeys...)

	// Slow writes (one pass of 50), fast reads: a single reader pass would
	// finish far ahead of the writers, so a fixed-count design would idle.
	writeOp := func(ctx context.Context, _ string) error {
		select {
		case <-time.After(20 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	readOp := func(ctx context.Context, _ string) error {
		select {
		case <-time.After(time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, r, window := runOverlapWindow(ctx, overlapConfig{
		writes:  overlapSide{workers: 4, keys: writeKeys, op: writeOp},
		reads:   overlapSide{workers: 8, keys: readKeys, op: readOp},
		budgets: budgets,
	})

	if w.outcome.err != nil {
		t.Fatalf("writer error: %v", w.outcome.err)
	}
	if r.outcome.err != nil {
		t.Fatalf("reader error: %v", r.outcome.err)
	}
	if window <= 0 {
		t.Fatalf("window must be positive, got %v", window)
	}
	// Writers complete exactly one pass.
	if w.ops != keys {
		t.Fatalf("writers must complete exactly one pass: got %d ops, want %d", w.ops, keys)
	}
	// Readers loop past a single pass: with 20ms writes vs 1ms reads the
	// readers must observe many more ops than keys, proving they stayed
	// under pressure for the whole writer window instead of idling.
	if r.ops <= keys {
		t.Fatalf("readers must loop until writers finish: got %d reads over %d keys (window %v)", r.ops, keys, window)
	}
	// Both rates share the same window: writer ops and reader ops over the
	// identical denominator, so neither side hides an idle tail.
	wantWRate := float64(w.ops) / window.Seconds()
	if diff := w.outcome.rate - wantWRate; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("writer rate %.3f must equal ops/window %.3f", w.outcome.rate, wantWRate)
	}
	wantRRate := float64(r.ops) / window.Seconds()
	if diff := r.outcome.rate - wantRRate; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("reader rate %.3f must equal ops/window %.3f", r.outcome.rate, wantRRate)
	}
	if len(window.String()) == 0 {
		t.Fatal("unreachable")
	}
}

// ETCD_PERF_PHASES parsing: empty means all phases, named subsets run only
// those, and unknown names fail loudly instead of silently running nothing.
func TestParsePerfPhases(t *testing.T) {
	got, err := parsePerfPhases("")
	if err != nil {
		t.Fatalf("empty filter must mean all phases, got error %v", err)
	}
	if got != nil {
		t.Fatalf("empty filter must return nil (all enabled), got %v", got)
	}
	got, err = parsePerfPhases("TxnWide")
	if err != nil {
		t.Fatalf("TxnWide must parse, got error %v", err)
	}
	if !phaseEnabled(got, "TxnWide") || phaseEnabled(got, "Put") {
		t.Fatalf("TxnWide-only filter must enable TxnWide and nothing else, got %v", got)
	}
	got, err = parsePerfPhases("TxnWide, OverwriteRead")
	if err != nil {
		t.Fatalf("multi-phase filter must parse, got error %v", err)
	}
	if !phaseEnabled(got, "TxnWide") || !phaseEnabled(got, "OverwriteRead") || phaseEnabled(got, "Get") {
		t.Fatalf("multi-phase filter mismatch, got %v", got)
	}
	if _, err := parsePerfPhases("TxnWid"); err == nil {
		t.Fatal("typo'd phase name must fail loudly, not silently run nothing")
	}
	if _, err := parsePerfPhases("TxnWide,Bogus"); err == nil {
		t.Fatal("unknown phase mixed into a valid filter must fail loudly")
	}
}

// A write error must cancel the readers and surface on both sides instead
// of hanging the window open.
func TestOverwriteReadWindowPropagatesWriteError(t *testing.T) {
	budgets := perfBudgets{
		phaseTimeout: 30 * time.Second,
		opTimeout:    5 * time.Second,
	}
	writeKeys := []string{"a", "b", "c", "d"}
	readKeys := []string{"a", "b", "c", "d"}
	writeOp := func(_ context.Context, key string) error {
		if key == "c" {
			return context.DeadlineExceeded
		}
		return nil
	}
	readOp := func(ctx context.Context, _ string) error {
		select {
		case <-time.After(5 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, r, _ := runOverlapWindow(ctx, overlapConfig{
		writes:  overlapSide{workers: 2, keys: writeKeys, op: writeOp},
		reads:   overlapSide{workers: 2, keys: readKeys, op: readOp},
		budgets: budgets,
	})
	if w.outcome.err == nil {
		t.Fatal("writer error must surface on the writer outcome")
	}
	if r.outcome.err == nil {
		t.Fatal("writer error must cancel the readers and surface there too")
	}
}
