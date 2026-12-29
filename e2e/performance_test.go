package e2e

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Budget thresholds for the load test, parsed from the environment.
type perfBudgets struct {
	maxP99       time.Duration
	minRate      float64
	phaseTimeout time.Duration
	opTimeout    time.Duration
}

// durationFromEnv parses name as a Go duration, falling back to fallback
// when unset. A malformed or non-positive value is fatal: silently
// ignoring a typo'd budget would invalidate the comparison the test
// exists for.
func durationFromEnv(t *testing.T, name, raw string, fallback time.Duration) time.Duration {
	t.Helper()
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		t.Fatalf("%s must be a positive duration, got %q", name, raw)
	}
	return d
}

func perfBudgetsFromEnv(t *testing.T) perfBudgets {
	t.Helper()
	b := perfBudgets{
		phaseTimeout: time.Minute,
		opTimeout:    5 * time.Second,
	}
	if raw := os.Getenv("ETCD_PERF_MAX_P99"); raw != "" {
		var err error
		b.maxP99, err = time.ParseDuration(raw)
		if err != nil || b.maxP99 <= 0 {
			t.Fatalf("ETCD_PERF_MAX_P99 must be a positive duration, got %q", raw)
		}
	}
	if raw := os.Getenv("ETCD_PERF_MIN_OPS_PER_SEC"); raw != "" {
		var err error
		b.minRate, err = strconv.ParseFloat(raw, 64)
		if err != nil || b.minRate <= 0 || math.IsNaN(b.minRate) || math.IsInf(b.minRate, 0) {
			t.Fatalf("ETCD_PERF_MIN_OPS_PER_SEC must be a positive finite number, got %q", raw)
		}
	}
	// Slow backends (e.g. cloud Oracle over WAN) need room beyond the
	// 1-minute phase / 5-second per-op defaults.
	b.phaseTimeout = durationFromEnv(t, "ETCD_PERF_PHASE_TIMEOUT", os.Getenv("ETCD_PERF_PHASE_TIMEOUT"), time.Minute)
	b.opTimeout = durationFromEnv(t, "ETCD_PERF_OP_TIMEOUT", os.Getenv("ETCD_PERF_OP_TIMEOUT"), 5*time.Second)
	return b
}

// Shared load-test fixture: 1000 keys, one 1KiB value, and a helper that
// runs one op over all keys and checks the budgets.
type perfFixture struct {
	t        *testing.T
	c        *clientv3.Client
	p        string
	budgets  perfBudgets
	requests int
	workers  int
	value    string
	keys     []string
}

func newPerfFixture(t *testing.T, c *clientv3.Client, p string, budgets perfBudgets) *perfFixture {
	t.Helper()
	const requests, workers = 1000, 8
	value := strings.Repeat("x", 1024)
	keys := make([]string, requests)
	for i := range keys {
		keys[i] = p + strconv.Itoa(i)
	}
	return &perfFixture{t: t, c: c, p: p, budgets: budgets, requests: requests, workers: workers, value: value, keys: keys}
}

// Machine-readable result line for the perf-compare harness (median over
// runs in CI). The human-readable Logf lines stay for direct reading.
func perfResult(t *testing.T, phase string, ops, rate float64, p50, p95, p99 time.Duration) {
	t.Helper()
	t.Logf("PERFRESULT phase=%s ops=%.0f rate=%.1f p50=%v p95=%v p99=%v",
		phase, ops, rate, p50, p95, p99)
}

func (f *perfFixture) run(phase string, op func(context.Context, string) error) {
	f.t.Helper()
	p50, p95, p99, rate, err := measure(f.t.Context(), f.workers, f.keys, op, f.budgets)
	noError(f.t, err)
	f.t.Logf("%d requests, %d workers: %.1f ops/s, p50=%v p95=%v p99=%v",
		f.requests, f.workers, rate, p50, p95, p99)
	perfResult(f.t, phase, float64(f.requests), rate, p50, p95, p99)
	if f.budgets.maxP99 > 0 && p99 > f.budgets.maxP99 {
		f.t.Errorf("p99 %v exceeds budget %v", p99, f.budgets.maxP99)
	}
	if f.budgets.minRate > 0 && rate < f.budgets.minRate {
		f.t.Errorf("throughput %.1f ops/s is below budget %.1f ops/s", rate, f.budgets.minRate)
	}
}

func (f *perfFixture) putPhase() bool {
	f.t.Helper()
	complete := false
	f.t.Run("Put", func(t *testing.T) {
		f.run("Put", func(ctx context.Context, key string) error {
			_, err := f.c.Put(ctx, key, f.value)
			return err
		})
		complete = true
	})
	return complete
}

func (f *perfFixture) txnPhase() {
	f.t.Helper()
	// k8s-style conditional write: compare the key's version, then write
	// the same key. Exercises the per-key revalidation path (compare key
	// == written key), the dominant txn shape of the apiserver.
	f.t.Run("Txn", func(t *testing.T) {
		f.run("Txn", func(ctx context.Context, key string) error {
			key = key + "/txn"
			resp, err := f.c.Txn(ctx).If(
				clientv3.Compare(clientv3.Version(key), "=", 0),
			).Then(
				clientv3.OpPut(key, f.value),
			).Else(
				clientv3.OpGet(key),
			).Commit()
			if err != nil {
				return err
			}
			if !resp.Succeeded {
				return fmt.Errorf("txn on fresh key %q did not succeed", key)
			}
			return nil
		})
	})
}

// Wide multi-op transaction: a version compare plus 10 puts in Then,
// exercising the transaction-tree prefetch (compare key plus every
// branch put in one bounded round instead of one read per op). Ten is
// the bottom of the 10-50 range: enough branch keys to matter, light
// enough for a throttled Oracle XE to answer inside the op budget.
// Split out of txnWidePhase to keep that method's nesting within the
// project's cognitive-complexity budget.
func (f *perfFixture) txnWideOp(rpc context.Context, key string) error {
	puts := make([]clientv3.Op, 10)
	for j := range puts {
		puts[j] = clientv3.OpPut(key+"/"+strconv.Itoa(j), f.value)
	}
	resp, err := f.c.Txn(rpc).If(
		clientv3.Compare(clientv3.Version(key+"/0"), "=", 0),
	).Then(puts...).Else(
		clientv3.OpGet(key + "/0"),
	).Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return fmt.Errorf("wide txn on fresh key %q did not succeed", key)
	}
	return nil
}

// Tail-sweep shape knobs (default: the historical 200-key, no-warmup run
// the CI perf-compare series is built on — defaults keep every existing
// comparison comparable; the sweep overrides them per run). Pure parsers
// keep the malformed-value rejections unit-testable; the FromEnv wrappers
// fail the test loudly on them.
func parseTxnWideKeys(raw string) (int, error) {
	if raw == "" {
		return 200, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("ETCD_PERF_TXNWIDE_KEYS must be a positive integer, got %q", raw)
	}
	return n, nil
}

func parseTxnWideWarmup(raw string) (int, error) {
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("ETCD_PERF_TXNWIDE_WARMUP must be a non-negative integer, got %q", raw)
	}
	return n, nil
}

func txnWideKeysFromEnv(t *testing.T) int {
	t.Helper()
	n, err := parseTxnWideKeys(os.Getenv("ETCD_PERF_TXNWIDE_KEYS"))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func txnWideWarmupFromEnv(t *testing.T) int {
	t.Helper()
	n, err := parseTxnWideWarmup(os.Getenv("ETCD_PERF_TXNWIDE_WARMUP"))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// Wide multi-op transactions over dedicated keys (8 workers): the
// prefetch round covers the compare key plus all 10 branch puts.
func (f *perfFixture) txnWidePhase() {
	f.t.Helper()
	f.t.Run("TxnWide", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		widekeys := txnWideKeysFromEnv(t)
		warmup := txnWideWarmupFromEnv(t)
		// Discarded warmup on throwaway keys: every sweep run restarts
		// the server, so the pool and the XE first-touch costs are cold
		// without this — p99 must reflect steady state, not startup.
		for i := 0; i < warmup; i++ {
			noError(t, f.txnWideOp(ctx, f.p+"wu/"+strconv.Itoa(i)))
		}
		keys := make([]string, widekeys)
		for i := range keys {
			keys[i] = f.p + "w/" + strconv.Itoa(i)
		}
		p50, p95, p99, rate, err := measure(ctx, 8, keys, f.txnWideOp, f.budgets)
		noError(t, err)
		t.Logf("%d wide txns (10 puts, 8 workers, %d warmup discarded): %.1f ops/s, p50=%v p95=%v p99=%v",
			widekeys, warmup, rate, p50, p95, p99)
		perfResult(t, "TxnWide", float64(widekeys), rate, p50, p95, p99)
	})
}

// Overwrite an existing key: the solo-put shape (fetch predecessor, link
// onto it) rather than the fresh-create shape the Put phase measures.
// Split out to keep the phase methods' nesting within the project's
// cognitive-complexity budget.
func (f *perfFixture) overwriteOp(rpc context.Context, key string) error {
	_, err := f.c.Put(rpc, key, f.value)
	return err
}

// Sequential (1 worker) and parallel (8 workers) overwrites of existing
// keys: the solo put fast path serves these in one commit unit each.
func (f *perfFixture) overwritePhase(name string, workers, nkeys int) {
	f.t.Helper()
	f.t.Run(name, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		keys := make([]string, nkeys)
		for i := range keys {
			keys[i] = f.p + name + "/" + strconv.Itoa(i)
			if _, err := f.c.Put(ctx, keys[i], f.value); err != nil {
				t.Fatal(err)
			}
		}
		p50, p95, p99, rate, err := measure(ctx, workers, keys, f.overwriteOp, f.budgets)
		noError(t, err)
		t.Logf("%d overwrites (%d workers): %.1f ops/s, p50=%v p95=%v p99=%v",
			nkeys, workers, rate, p50, p95, p99)
		perfResult(t, name, float64(nkeys), rate, p50, p95, p99)
	})
}

// overlapOutcome carries one side's result plus how many ops it completed
// inside the shared window. The reader count can exceed the key count:
// readers loop until the writers finish, so the fast side never idles.
type overlapOutcome struct {
	outcome mixedOutcome
	ops     int
}

// overlapSide bundles one side's worker fan-out for the shared-window
// measurement below: how many workers, which keys, and what one op does.
type overlapSide struct {
	workers int
	keys    []string
	op      func(context.Context, string) error
}

// overlapConfig bundles the shared-window measurement's inputs. A struct
// (not a long parameter list) so the entry point stays within the
// project's function-parameter budget.
type overlapConfig struct {
	writes  overlapSide
	reads   overlapSide
	budgets perfBudgets
}

// One writer pass over the side's keys (each key exactly once), fanning out
// over its workers. Split out of runOverlapWindow to keep each function's
// cognitive complexity within the project's budget.
func overlapWriteOnce(run context.Context, stop context.CancelCauseFunc, side overlapSide, opTimeout time.Duration) ([]time.Duration, error) {
	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	per := make([][]time.Duration, side.workers)
	for worker := range side.workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := worker; i < len(side.keys) && run.Err() == nil; i += side.workers {
				rpc, done := context.WithTimeout(run, opTimeout)
				sent := time.Now()
				err := side.op(rpc, side.keys[i])
				lat := time.Since(sent)
				done()
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					stop(err)
					return
				}
				per[worker] = append(per[worker], lat)
			}
		}(worker)
	}
	wg.Wait()
	var lat []time.Duration
	for _, p := range per {
		lat = append(lat, p...)
	}
	select {
	case err := <-errCh:
		return lat, err
	default:
		return lat, nil
	}
}

// Reader loop until the writers finish, fanning out over its workers and
// cycling over the keys. Split out of runOverlapWindow for the same reason
// as overlapWriteOnce.
func overlapReadUntilDone(run context.Context, stop context.CancelCauseFunc, side overlapSide, opTimeout time.Duration, writerDone <-chan struct{}) ([]time.Duration, int64, error) {
	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	per := make([][]time.Duration, side.workers)
	counts := make([]int64, side.workers)
	for worker := range side.workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := worker; ; i += side.workers {
				select {
				case <-writerDone:
					return
				default:
				}
				if run.Err() != nil {
					return
				}
				rpc, done := context.WithTimeout(run, opTimeout)
				sent := time.Now()
				err := side.op(rpc, side.keys[i%len(side.keys)])
				lat := time.Since(sent)
				done()
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					stop(err)
					return
				}
				per[worker] = append(per[worker], lat)
				counts[worker]++
			}
		}(worker)
	}
	wg.Wait()
	var lat []time.Duration
	for _, p := range per {
		lat = append(lat, p...)
	}
	var n int64
	for _, c := range counts {
		n += c
	}
	select {
	case err := <-errCh:
		return lat, n, err
	default:
		return lat, n, nil
	}
}

// runOverlapWindow runs writers (each key exactly once) and readers (looping
// over the keys until the writers finish) from one shared start barrier, and
// measures both sides over the same window [start, writers-done]. Overlap is
// guaranteed by construction: readers start with the writers and stop only
// after the writers stop, so neither side ever runs alone. A slow reader is
// covered the same way — it simply completes fewer looping passes, while the
// window still spans the full writer duration. Any op error cancels the other
// side and surfaces on both outcomes.
func runOverlapWindow(parent context.Context, cfg overlapConfig) (w overlapOutcome, r overlapOutcome, window time.Duration) {
	run, stop := context.WithCancelCause(parent)
	defer stop(nil)
	start := make(chan struct{})
	writerDone := make(chan struct{})

	type writeRes struct {
		lat []time.Duration
		err error
	}
	type readRes struct {
		lat []time.Duration
		ops int64
		err error
	}

	// Writers: one pass over the keys, then close writerDone to release
	// the readers. The window ends here.
	writeCh := make(chan writeRes, 1)
	go func() {
		defer close(writerDone)
		<-start
		lat, err := overlapWriteOnce(run, stop, cfg.writes, cfg.budgets.opTimeout)
		writeCh <- writeRes{lat, err}
	}()

	// Readers: loop until the writers finish, so the fast side never idles
	// while the slow side is still under pressure.
	readCh := make(chan readRes, 1)
	go func() {
		<-start
		lat, n, err := overlapReadUntilDone(run, stop, cfg.reads, cfg.budgets.opTimeout, writerDone)
		readCh <- readRes{lat, n, err}
	}()

	t0 := time.Now()
	close(start)
	wres := <-writeCh
	window = time.Since(t0)
	// Freeze the window at writers-done: late reader bookkeeping after
	// writerDone must not stretch either side's rate window.
	rres := <-readCh

	w.outcome.rate, w.outcome.p50, w.outcome.p95, w.outcome.p99 = summarizeLatencies(wres.lat, window)
	w.outcome.err = wres.err
	w.ops = len(cfg.writes.keys)
	r.outcome.rate, r.outcome.p50, r.outcome.p95, r.outcome.p99 = summarizeLatencies(rres.lat, window)
	r.outcome.err = rres.err
	r.ops = int(rres.ops)
	if ctxErr := context.Cause(run); ctxErr != nil && wres.err == nil && rres.err == nil {
		w.outcome.err = ctxErr
		r.outcome.err = ctxErr
	}
	return w, r, window
}

// summarizeLatencies sorts one side's per-op latencies and derives
// p50/p95/p99 plus the rate over the shared window (not each side's own
// elapsed, which would hide the idle tail the overlap design removes).
func summarizeLatencies(lat []time.Duration, window time.Duration) (rate float64, p50, p95, p99 time.Duration) {
	if len(lat) == 0 || window <= 0 {
		return 0, 0, 0, 0
	}
	slices.Sort(lat)
	percentile := func(p int) time.Duration { return lat[(len(lat)*p+99)/100-1] }
	return float64(len(lat)) / window.Seconds(), percentile(50), percentile(95), percentile(99)
}

// Concurrent overwrites and point Gets sharing the server: writes ride the
// solo path (one commit unit each, fsync serialized across writers) while
// reads ride the read side, so write-serialization pressure on readers is
// visible in one window. Both sides touch the same 500 keys with the same
// 1 KiB value, so a Get racing an overwrite still observes the expected
// value either way. Both sides start at one barrier and the readers loop
// until the writers finish, so the window fully overlaps by construction:
// the fast side never finishes early and leaves the other side running
// alone. Reports both rates (OverwriteRW for the writers, GetRW for the
// readers) over that same window.
func (f *perfFixture) overwriteReadPhase() {
	f.t.Helper()
	f.t.Run("OverwriteRead", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const rwkeys = 500
		keys := make([]string, rwkeys)
		for i := range keys {
			keys[i] = f.p + "m/" + strconv.Itoa(i)
			if _, err := f.c.Put(ctx, keys[i], f.value); err != nil {
				t.Fatal(err)
			}
		}
		w, r, window := runOverlapWindow(ctx, overlapConfig{
			writes:  overlapSide{workers: 4, keys: keys, op: f.overwriteOp},
			reads:   overlapSide{workers: 8, keys: keys, op: f.mixedGetOp},
			budgets: f.budgets,
		})
		noError(t, w.outcome.err)
		noError(t, r.outcome.err)
		t.Logf("mixed read/write over shared %.0fms window: overwrite %.1f ops/s (p50=%v p95=%v p99=%v) + get %.1f ops/s (p50=%v p95=%v p99=%v, %d reads)",
			window.Seconds()*1000, w.outcome.rate, w.outcome.p50, w.outcome.p95, w.outcome.p99,
			r.outcome.rate, r.outcome.p50, r.outcome.p95, r.outcome.p99, r.ops)
		perfResult(t, "OverwriteRW", float64(w.ops), w.outcome.rate, w.outcome.p50, w.outcome.p95, w.outcome.p99)
		perfResult(t, "GetRW", float64(r.ops), r.outcome.rate, r.outcome.p50, r.outcome.p95, r.outcome.p99)
	})
}

// One sequential DeleteRange over an existing key.
func (f *perfFixture) deleteSeqOp(rpc context.Context, key string) error {
	resp, err := f.c.Delete(rpc, key)
	if err != nil {
		return err
	}
	if resp.Deleted != 1 {
		return fmt.Errorf("delete of existing key %q removed %d", key, resp.Deleted)
	}
	return nil
}

// Sequential deletes of pre-created keys: the solo delete fast path
// serves each in one commit unit.
func (f *perfFixture) deleteSeqPhase() {
	f.deletePhase("DeleteSeq", "d/", f.deleteSeqOp, "sequential deletes")
}

// Shared setup for the sequential delete phases: pre-create 200 keys,
// measure one op per key, log the result. Split out so the two phases
// do not duplicate the subtest boilerplate.
func (f *perfFixture) deletePhase(name, prefix string, op func(context.Context, string) error, verb string) {
	f.t.Helper()
	f.t.Run(name, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const delkeys = 200
		keys := make([]string, delkeys)
		for i := range keys {
			keys[i] = f.p + prefix + strconv.Itoa(i)
			if _, err := f.c.Put(ctx, keys[i], f.value); err != nil {
				t.Fatal(err)
			}
		}
		p50, p95, p99, rate, err := measure(ctx, 1, keys, op, f.budgets)
		noError(t, err)
		t.Logf("%d %s: %.1f ops/s, p50=%v p95=%v p99=%v",
			delkeys, verb, rate, p50, p95, p99)
		perfResult(t, name, float64(delkeys), rate, p50, p95, p99)
	})
}

// One apiserver-style CAS delete: Get then version-guarded DeleteRange in
// a Txn (3 RPCs), the shape apiserver deletions take.
func (f *perfFixture) deleteCASOp(rpc context.Context, key string) error {
	g, err := f.c.Get(rpc, key)
	if err != nil {
		return err
	}
	if len(g.Kvs) != 1 {
		return fmt.Errorf("delete-cas setup: %q has %d kvs", key, len(g.Kvs))
	}
	txn, err := f.c.Txn(rpc).If(
		clientv3.Compare(clientv3.Version(key), "=", g.Kvs[0].Version),
	).Then(
		clientv3.OpDelete(key),
	).Commit()
	if err != nil {
		return err
	}
	if !txn.Succeeded {
		return fmt.Errorf("delete-cas on key %q did not succeed", key)
	}
	return nil
}

// Sequential version-guarded CAS deletes over pre-created keys.
func (f *perfFixture) deleteCASPhase() {
	f.deletePhase("DeleteCAS", "c/", f.deleteCASOp, "sequential CAS deletes")
}

// Grow one key to `versions` revisions, then hammer it sequentially:
// solo latency must not grow with history (point lookups only), while a
// history-sized GROUP BY snapshot would.
func (f *perfFixture) growHistory(ctx context.Context, t *testing.T, key string, versions int) {
	t.Helper()
	for i := range versions {
		if _, err := f.c.Put(ctx, key, strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
}

// Repeated overwrites of a history-grown key (1 worker): the solo put
// fast path must not slow down as the event log grows.
func (f *perfFixture) grownOverwritePhase() {
	f.t.Helper()
	f.t.Run("GrownOverwrite", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		const grownops = 200
		key := f.p + "grown/put"
		f.growHistory(ctx, t, key, 2000)
		keys := make([]string, grownops)
		for i := range keys {
			keys[i] = key
		}
		p50, p95, p99, rate, err := measure(ctx, 1, keys, f.overwriteOp, f.budgets)
		noError(t, err)
		t.Logf("%d overwrites on 2000-version history: %.1f ops/s, p50=%v p95=%v p99=%v",
			grownops, rate, p50, p95, p99)
		perfResult(t, "GrownOverwrite", float64(grownops), rate, p50, p95, p99)
	})
}

// Delete-plus-recreate cycles (2 RPCs/op, stated) on a history-grown key:
// each delete runs against thousands of prior versions.
func (f *perfFixture) grownDeleteOp(rpc context.Context, key string) error {
	if _, err := f.c.Delete(rpc, key); err != nil {
		return err
	}
	_, err := f.c.Put(rpc, key, f.value)
	return err
}

// Repeated delete cycles on a history-grown key (1 worker): the solo
// delete fast path must not slow down as the event log grows.
func (f *perfFixture) grownDeletePhase() {
	f.t.Helper()
	f.t.Run("GrownDelete", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		const grownops = 100
		key := f.p + "grown/del"
		f.growHistory(ctx, t, key, 2000)
		keys := make([]string, grownops)
		for i := range keys {
			keys[i] = key
		}
		p50, p95, p99, rate, err := measure(ctx, 1, keys, f.grownDeleteOp, f.budgets)
		noError(t, err)
		t.Logf("%d delete cycles on 2000-version history: %.1f ops/s, p50=%v p95=%v p99=%v",
			grownops, rate, p50, p95, p99)
		perfResult(t, "GrownDelete", float64(grownops), rate, p50, p95, p99)
	})
}

// Sequential overwrite sweep over a large existing key set (1 worker):
// the mirror shape (`etcdctl make-mirror` re-run) the unary fast lane
// serves without a fetch round trip per key.
func (f *perfFixture) mirrorSweepPhase() {
	f.t.Helper()
	f.t.Run("MirrorSweep", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		const sweepkeys = 2000
		keys := make([]string, sweepkeys)
		for i := range keys {
			keys[i] = f.p + "m/" + strconv.Itoa(i)
			if _, err := f.c.Put(ctx, keys[i], f.value); err != nil {
				t.Fatal(err)
			}
		}
		p50, p95, p99, rate, err := measure(ctx, 1, keys, f.overwriteOp, f.budgets)
		noError(t, err)
		t.Logf("%d-key sequential overwrite sweep: %.1f ops/s, p50=%v p95=%v p99=%v",
			sweepkeys, rate, p50, p95, p99)
		perfResult(t, "MirrorSweep", float64(sweepkeys), rate, p50, p95, p99)
	})
}

// One apiserver-style CAS: Get then conditional Put on ModRevision
// (2 RPCs on a 2-byte value). Split out of casRun to keep that method's
// nesting within the project's cognitive-complexity budget.
func (f *perfFixture) casOnceOp(rpc context.Context, key string) error {
	g, err := f.c.Get(rpc, key)
	if err != nil {
		return err
	}
	if len(g.Kvs) != 1 {
		return fmt.Errorf("cas setup: %q has %d kvs", key, len(g.Kvs))
	}
	txn, err := f.c.Txn(rpc).If(
		clientv3.Compare(clientv3.ModRevision(key), "=", g.Kvs[0].ModRevision),
	).Then(
		clientv3.OpPut(key, "v1"),
	).Commit()
	if err != nil {
		return err
	}
	if !txn.Succeeded {
		return fmt.Errorf("cas key %q lost its compare", key)
	}
	return nil
}

// apiserver steady state: small-value CAS on ModRevision. Keys are
// partitioned by worker (key i runs on worker i%workers), so there is
// no cross-worker contention; the sequential variant shows single-flight
// latency, the parallel one read parallelism. Dedicated keys keep the Put
// phase values untouched for Get below.
func (f *perfFixture) casRun(name string, workers, nkeys int) {
	f.t.Helper()
	f.t.Run(name, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		keys := make([]string, nkeys)
		for i := range keys {
			keys[i] = f.p + "c/" + strconv.Itoa(i)
			if _, err := f.c.Put(ctx, keys[i], "v0"); err != nil {
				t.Fatal(err)
			}
		}
		p50, p95, p99, rate, err := measure(ctx, workers, keys, f.casOnceOp, f.budgets)
		noError(t, err)
		t.Logf("%d mod-revision CAS updates (%d workers, small values): %.1f ops/s, p50=%v p95=%v p99=%v",
			nkeys, workers, rate, p50, p95, p99)
		perfResult(t, name, float64(nkeys), rate, p50, p95, p99)
	})
}

func (f *perfFixture) getPhase() {
	f.t.Helper()
	f.t.Run("Get", func(t *testing.T) {
		f.run("Get", func(ctx context.Context, key string) error {
			r, err := f.c.Get(ctx, key)
			if err != nil {
				return err
			}
			if len(r.Kvs) != 1 || string(r.Kvs[0].Key) != key || string(r.Kvs[0].Value) != f.value {
				return fmt.Errorf("incorrect Get result for %q", key)
			}
			return nil
		})
	})
}

func (f *perfFixture) rangePhase() {
	f.t.Helper()
	f.t.Run("Range", func(t *testing.T) {
		// Self-contained prefix scan: 500 dedicated keys, 50 scans
		// bounded to 100 rows. Exercises the list/live-range pushdown.
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const rangekeys = 500
		for i := range rangekeys {
			if _, err := f.c.Put(ctx, f.p+"r/"+strconv.Itoa(i), f.value); err != nil {
				t.Fatal(err)
			}
		}
		const scans = 50
		lat := make([]time.Duration, scans)
		for i := range scans {
			start := time.Now()
			r, err := f.c.Get(ctx, f.p+"r/", clientv3.WithPrefix(), clientv3.WithLimit(100))
			lat[i] = time.Since(start)
			noError(t, err)
			if len(r.Kvs) != 100 || r.Count != int64(rangekeys) {
				t.Fatalf("prefix scan: got %d rows count %d, want 100 rows count %d", len(r.Kvs), r.Count, rangekeys)
			}
		}
		var total time.Duration
		for _, d := range lat {
			total += d
		}
		slices.Sort(lat)
		p50, p95, p99 := lat[len(lat)/2], lat[(len(lat)*95+99)/100-1], lat[len(lat)-1]
		t.Logf("%d prefix scans (limit 100 over %d keys, 1 RPC each): %.1f scans/s, p50=%v p95=%v p99=%v",
			scans, rangekeys, float64(scans)/total.Seconds(), p50, p95, p99)
		perfResult(t, "Range", float64(scans), float64(scans)/total.Seconds(), p50, p95, p99)
	})
}

func (f *perfFixture) watchPhase() {
	f.t.Helper()
	f.t.Run("Watch", func(t *testing.T) {
		// Live fan-out: one watcher, 200 sequential puts, count events.
		wctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		wch := f.c.Watch(wctx, f.p+"w/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
		select {
		case r := <-wch:
			if !r.Created {
				t.Fatalf("expected watch creation response, got %+v", r)
			}
		case <-wctx.Done():
			t.Fatalf("waiting for watch creation: %v", wctx.Err())
		}
		const events = 200
		start := time.Now()
		for i := range events {
			if _, err := f.c.Put(wctx, f.p+"w/"+strconv.Itoa(i), f.value); err != nil {
				t.Fatal(err)
			}
		}
		got := 0
		for got < events {
			select {
			case r, ok := <-wch:
				if !ok {
					t.Fatalf("watch closed after %d/%d events", got, events)
				}
				if err := r.Err(); err != nil {
					t.Fatal(err)
				}
				got += len(r.Events)
			case <-wctx.Done():
				t.Fatalf("waiting for watch events: %v (got %d/%d)", wctx.Err(), got, events)
			}
		}
		elapsed := time.Since(start)
		t.Logf("%d puts + %d events: %.1f events/s, elapsed %v", events, got, float64(got)/elapsed.Seconds(), elapsed)
		perfResult(t, "Watch", float64(events), float64(got)/elapsed.Seconds(), 0, 0, 0)
	})
}

func (f *perfFixture) watchFanoutPhase() {
	f.t.Helper()
	f.t.Run("WatchFanout", func(t *testing.T) {
		// apiserver fan-out: several watchers on the same prefix, one
		// writer. Measures end-to-end delivery delay to every watcher.
		wctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		const watchers = 5
		const events = 100
		ws := make([]clientv3.WatchChan, watchers)
		for i := range ws {
			ws[i] = f.c.Watch(wctx, f.p+"f/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
			f.awaitWatchCreated(t, wctx, ws[i], i)
		}
		start := time.Now()
		for i := range events {
			if _, err := f.c.Put(wctx, f.p+"f/"+strconv.Itoa(i), f.value); err != nil {
				t.Fatal(err)
			}
		}
		// Delivery lag isolated from put throughput: time from the last
		// put to every watcher caught up.
		putDone := time.Now()
		for i := range ws {
			f.drainWatcher(t, wctx, ws[i], i, events)
		}
		drain := time.Since(putDone)
		elapsed := time.Since(start)
		t.Logf("%d watchers x %d events: %.1f events/s per watcher, elapsed %v (post-put drain %v)",
			watchers, events, float64(events)/elapsed.Seconds(), elapsed, drain)
		perfResult(t, "WatchFanout", float64(watchers*events), float64(events)/elapsed.Seconds(), 0, 0, 0)
		t.Logf("PERFRESULT_DRAIN phase=WatchFanout drain=%v", drain)
	})
}

// awaitWatchCreated waits for one watcher's creation response. Split out
// of watchFanoutPhase to keep that method's nesting within the project's
// cognitive-complexity budget.
func (f *perfFixture) awaitWatchCreated(t *testing.T, wctx context.Context, ch clientv3.WatchChan, index int) {
	t.Helper()
	select {
	case r := <-ch:
		if !r.Created {
			t.Fatalf("watcher %d: expected creation response, got %+v", index, r)
		}
	case <-wctx.Done():
		t.Fatalf("watcher %d: waiting for creation: %v", index, wctx.Err())
	}
}

// drainWatcher collects events watcher events, failing on close, error, or
// timeout. Split out of watchFanoutPhase for the same reason as above.
func (f *perfFixture) drainWatcher(t *testing.T, wctx context.Context, ch clientv3.WatchChan, index, events int) {
	t.Helper()
	got := 0
	for got < events {
		select {
		case r, ok := <-ch:
			if !ok {
				t.Fatalf("watcher %d closed after %d/%d events", index, got, events)
			}
			if err := r.Err(); err != nil {
				t.Fatal(err)
			}
			got += len(r.Events)
		case <-wctx.Done():
			t.Fatalf("watcher %d: waiting for events: %v (got %d/%d)", index, wctx.Err(), got, events)
		}
	}
}

func (f *perfFixture) leaseExpiryPhase() {
	f.t.Helper()
	f.t.Run("LeaseExpiry", func(t *testing.T) {
		// Mass expiry: 300 leased keys, one short TTL. Measures drain
		// time from deadline to zero keys (tick delay + delete cost).
		ctx := t.Context()
		grant, err := f.c.Grant(ctx, 2)
		noError(t, err)
		// Keep the lease alive while the 300 setup puts run: on slow
		// disks the sequential puts alone can outlast the 2s TTL, which
		// would fail the puts instead of measuring the drain.
		stopKeepAlive := keepAliveDuring(t, ctx, f.c, grant.ID)
		const leased = 300
		for i := range leased {
			if _, err := f.c.Put(ctx, f.p+"l/"+strconv.Itoa(i), f.value, clientv3.WithLease(grant.ID)); err != nil {
				stopKeepAlive()
				t.Fatal(err)
			}
		}
		stopKeepAlive()
		deadline := time.Now().Add(2 * time.Second)
		if d := time.Until(deadline); d > 0 {
			time.Sleep(d)
		}
		start := time.Now()
		for {
			r, err := f.c.Get(ctx, f.p+"l/", clientv3.WithPrefix(), clientv3.WithCountOnly())
			noError(t, err)
			if r.Count == 0 {
				break
			}
			if time.Since(start) > time.Minute {
				t.Fatalf("lease expiry did not drain 300 keys within a minute (%d remain)", r.Count)
			}
			time.Sleep(50 * time.Millisecond)
		}
		drain := time.Since(start)
		t.Logf("300-key expiry drained in %v", drain)
		perfResult(t, "LeaseExpiry", 300, 300/drain.Seconds(), 0, 0, 0)
	})
}

type mixedOutcome struct {
	rate          float64
	p50, p95, p99 time.Duration
	err           error
}

// One mixed-load Get: exact key and value match. Split out of
// getListPhase to keep that method's nesting within the project's
// cognitive-complexity budget.
func (f *perfFixture) mixedGetOp(rpc context.Context, key string) error {
	r, err := f.c.Get(rpc, key)
	if err != nil {
		return err
	}
	if len(r.Kvs) != 1 || string(r.Kvs[0].Key) != key || string(r.Kvs[0].Value) != f.value {
		return fmt.Errorf("incorrect Get result for %q", key)
	}
	return nil
}

// One churn sequence: fresh put, overwrite with a distinct value,
// read-back asserting the overwrite is visible, delete asserting one
// removal. Split out of mixedChurnPhase to keep that method's nesting
// within the project's cognitive-complexity budget.
func (f *perfFixture) mixedChurnOp(rpc context.Context, key, updated string) error {
	if _, err := f.c.Put(rpc, key, f.value); err != nil {
		return err
	}
	if _, err := f.c.Put(rpc, key, updated); err != nil {
		return err
	}
	r, err := f.c.Get(rpc, key)
	if err != nil {
		return err
	}
	if len(r.Kvs) != 1 || string(r.Kvs[0].Value) != updated {
		return fmt.Errorf("incorrect mixed-churn Get result for %q", key)
	}
	d, err := f.c.Delete(rpc, key)
	if err != nil {
		return err
	}
	if d.Deleted != 1 {
		return fmt.Errorf("mixed-churn delete of %q removed %d keys, want 1", key, d.Deleted)
	}
	return nil
}

// Concurrent heterogeneous churn: per key, fresh put, overwrite with a
// distinct value, read-back asserting the overwrite is visible, delete
// asserting one removal. Workers partition the keys, so each key's
// sequence stays ordered on one worker (every assertion is
// deterministic), while fresh inserts, overwrites, reads, and tombstones
// from all workers contend and batch together server-side — the
// mirror/update-storm shape no homogeneous phase produces, and the one
// OverwriteRead (writes plus reads only) and the sequential Grown
// phases (one worker, one op kind) do not cover. Throughput is
// sequences/s (one sequence is four RPCs). A final prefix-emptiness
// check fails loudly on any leaked churn key.
func (f *perfFixture) mixedChurnPhase() {
	f.t.Helper()
	f.t.Run("MixedChurn", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const churnkeys = 1000
		updated := strings.Repeat("y", 1024)
		keys := make([]string, churnkeys)
		for i := range keys {
			keys[i] = f.p + "churn/" + strconv.Itoa(i)
		}
		p50, p95, p99, rate, err := measure(ctx, 8, keys, func(rpc context.Context, key string) error {
			return f.mixedChurnOp(rpc, key, updated)
		}, f.budgets)
		noError(t, err)
		t.Logf("%d churn sequences (4 ops each, 8 workers): %.1f sequences/s (%.1f ops/s), p50=%v p95=%v p99=%v",
			churnkeys, rate, rate*4, p50, p95, p99)
		perfResult(t, "MixedChurn", float64(churnkeys), rate, p50, p95, p99)
		r, err := f.c.Get(ctx, f.p+"churn/", clientv3.WithPrefix(), clientv3.WithCountOnly())
		noError(t, err)
		if r.Count != 0 {
			t.Fatalf("%d mixed-churn keys remain under %q", r.Count, f.p+"churn/")
		}
	})
}

// One mixed-load prefix scan: 100 rows with the exact total. Split out
// of getListPhase for the same reason.
func (f *perfFixture) mixedListOp(listkeys int) func(context.Context, string) error {
	return func(rpc context.Context, _ string) error {
		r, err := f.c.Get(rpc, f.p+"g/", clientv3.WithPrefix(), clientv3.WithLimit(100))
		if err != nil {
			return err
		}
		if len(r.Kvs) != 100 || r.Count != int64(listkeys) {
			return fmt.Errorf("prefix scan: got %d rows count %d", len(r.Kvs), r.Count)
		}
		return nil
	}
}

// Concurrent point Gets and prefix Lists sharing the server: with
// snapshot reads there is no read-side exclusion, so mixed read
// load must proceed in parallel. Reports both rates from one window.
func (f *perfFixture) getListPhase() {
	f.t.Helper()
	f.t.Run("GetList", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const listkeys = 500
		for i := range listkeys {
			if _, err := f.c.Put(ctx, f.p+"g/"+strconv.Itoa(i), f.value); err != nil {
				t.Fatal(err)
			}
		}
		getCh := make(chan mixedOutcome, 1)
		listCh := make(chan mixedOutcome, 1)
		go func() {
			p50, p95, p99, rate, err := measure(ctx, 8, f.keys, f.mixedGetOp, f.budgets)
			getCh <- mixedOutcome{rate, p50, p95, p99, err}
		}()
		scans := make([]string, 200)
		for i := range scans {
			scans[i] = strconv.Itoa(i)
		}
		go func() {
			p50, p95, p99, rate, err := measure(ctx, 4, scans, f.mixedListOp(listkeys), f.budgets)
			listCh <- mixedOutcome{rate, p50, p95, p99, err}
		}()
		g := <-getCh
		l := <-listCh
		noError(t, g.err)
		noError(t, l.err)
		t.Logf("mixed load: Get %.1f ops/s (p50=%v p95=%v p99=%v) + List %.1f scans/s (p50=%v p95=%v p99=%v)",
			g.rate, g.p50, g.p95, g.p99, l.rate, l.p50, l.p95, l.p99)
		perfResult(t, "GetMixed", float64(len(f.keys)), g.rate, g.p50, g.p95, g.p99)
		perfResult(t, "ListMixed", float64(len(scans)), l.rate, l.p50, l.p95, l.p99)
	})
}

// keepAliveDuring renews id until the returned stop func runs, then
// waits for the client stream to close. Draining the responses is
// mandatory: an unconsumed channel stalls renewals and the lease would
// expire early.
func keepAliveDuring(t *testing.T, ctx context.Context, c *clientv3.Client, id clientv3.LeaseID) (stop func()) {
	t.Helper()
	keepCtx, cancel := context.WithCancel(ctx)
	keepCh, err := c.KeepAlive(keepCtx, id)
	noError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		renewals := 0
		for range keepCh {
			renewals++
		}
		t.Logf("lease %x renewed %d times during setup", id, renewals)
	}()
	return func() {
		cancel()
		<-done
	}
}

// Known performance phase names for ETCD_PERF_PHASES filtering. The names
// match the PERFRESULT phase keys the harness parses (plus the two umbrella
// subtest names OverwriteRead and GetList whose results report under their
// child keys).
var knownPerfPhases = []string{
	"Put", "Txn", "TxnWide",
	"Overwrite1", "Overwrite8", "OverwriteRead",
	"DeleteSeq", "DeleteCAS",
	"GrownOverwrite", "GrownDelete", "MirrorSweep",
	"CAS", "CASParallel",
	"Get", "Range", "GetList", "MixedChurn",
	"Watch", "WatchFanout", "LeaseExpiry",
}

// parsePerfPhases parses a comma-separated ETCD_PERF_PHASES value: unset
// (exactly "") means all phases, otherwise only the named ones run. A
// set-but-blank value and an empty entry inside the list are both errors
// (loud, never a silent empty run from a typo or a stray comma): an empty
// filter that silently ran nothing — or everything — would pass vacuously.
func parsePerfPhases(raw string) (map[string]bool, error) {
	if raw == "" {
		return nil, nil
	}
	if strings.TrimSpace(raw) == "" {
		return nil, fmt.Errorf("ETCD_PERF_PHASES is set but blank (%q): unset it to run all phases or name phases from: %s", raw, strings.Join(knownPerfPhases, ", "))
	}
	known := make(map[string]bool, len(knownPerfPhases))
	for _, name := range knownPerfPhases {
		known[name] = true
	}
	enabled := make(map[string]bool)
	for _, part := range strings.Split(raw, ",") {
		name := strings.TrimSpace(part)
		if name == "" {
			return nil, fmt.Errorf("empty ETCD_PERF_PHASES entry in %q: remove the stray comma (known: %s)", raw, strings.Join(knownPerfPhases, ", "))
		}
		if !known[name] {
			return nil, fmt.Errorf("unknown ETCD_PERF_PHASES entry %q (known: %s)", name, strings.Join(knownPerfPhases, ", "))
		}
		enabled[name] = true
	}
	return enabled, nil
}

// resolvePerfPhases maps the (present, raw) ETCD_PERF_PHASES lookup to the
// enabled set, keeping the unset/explicit-empty distinction unit-testable
// without a *testing.T: unset runs all phases (nil), while an explicitly
// empty value is malformed — it would otherwise pass vacuously (or run
// everything by accident) — so it fails loudly instead of succeeding
// silently.
func resolvePerfPhases(present bool, raw string) (map[string]bool, error) {
	if !present {
		return nil, nil
	}
	if raw == "" {
		return nil, fmt.Errorf("ETCD_PERF_PHASES is explicitly empty: unset it to run all phases or name phases from: %s", strings.Join(knownPerfPhases, ", "))
	}
	return parsePerfPhases(raw)
}

func perfPhasesFromEnv(t *testing.T) map[string]bool {
	t.Helper()
	raw, ok := os.LookupEnv("ETCD_PERF_PHASES")
	enabled, err := resolvePerfPhases(ok, raw)
	if err != nil {
		t.Fatal(err)
	}
	return enabled
}

func phaseEnabled(enabled map[string]bool, name string) bool {
	return enabled == nil || enabled[name]
}

func TestPerformance(t *testing.T) {
	if os.Getenv("ETCD_PERF") != "1" {
		t.Skip("set ETCD_PERF=1 to run the load test")
	}
	budgets := perfBudgetsFromEnv(t)
	// Phase filter for tail sweeps (e.g. ETCD_PERF_PHASES=TxnWide): the
	// default (unset) still runs every phase, so the CI perf-compare and
	// all budget gates are unaffected. Filtered phases are self-contained
	// (dedicated key prefixes); Get reads Put's keys, so enabling Get
	// without Put fails loudly on missing keys instead of silently passing.
	enabled := perfPhasesFromEnv(t)

	targets(t, func(t *testing.T, c *clientv3.Client, p string) {
		f := newPerfFixture(t, c, p, budgets)
		if phaseEnabled(enabled, "Put") {
			if !f.putPhase() {
				return
			}
		} else if phaseEnabled(enabled, "Get") {
			t.Fatal("ETCD_PERF_PHASES enables Get without Put, but Get reads Put's keys; enable both")
		}
		// Table-driven so the phase filter adds one branch per phase
		// instead of one nesting level each: straight-line code stays
		// within the project's cognitive-complexity budget no matter how
		// many phases the suite grows to.
		phases := []struct {
			name string
			run  func()
		}{
			{"Txn", f.txnPhase},
			{"TxnWide", f.txnWidePhase},
			{"Overwrite1", func() { f.overwritePhase("Overwrite1", 1, 200) }},
			{"Overwrite8", func() { f.overwritePhase("Overwrite8", 8, 1000) }},
			{"OverwriteRead", f.overwriteReadPhase},
			{"DeleteSeq", f.deleteSeqPhase},
			{"DeleteCAS", f.deleteCASPhase},
			{"GrownOverwrite", f.grownOverwritePhase},
			{"GrownDelete", f.grownDeletePhase},
			{"MirrorSweep", f.mirrorSweepPhase},
			{"CAS", func() { f.casRun("CAS", 1, 200) }},
			{"CASParallel", func() { f.casRun("CASParallel", 8, 200) }},
			{"Get", f.getPhase},
			{"Range", f.rangePhase},
			{"GetList", f.getListPhase},
			{"MixedChurn", f.mixedChurnPhase},
			{"Watch", f.watchPhase},
			{"WatchFanout", f.watchFanoutPhase},
			{"LeaseExpiry", f.leaseExpiryPhase},
		}
		for _, ph := range phases {
			if phaseEnabled(enabled, ph.name) {
				ph.run()
			}
		}
	})
}

func measure(parent context.Context, workers int, keys []string, op func(context.Context, string) error, budgets perfBudgets) (p50, p95, p99 time.Duration, rate float64, err error) {
	ctx, cancel := context.WithTimeoutCause(parent, budgets.phaseTimeout, fmt.Errorf("load phase exceeded %v", budgets.phaseTimeout))
	defer cancel()
	run, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	latencies := make([]time.Duration, len(keys))
	var wg sync.WaitGroup
	start := time.Now()
	for worker := range workers {
		wg.Go(func() {
			for i := worker; i < len(keys) && run.Err() == nil; i += workers {
				rpc, done := context.WithTimeout(run, budgets.opTimeout)
				sent := time.Now()
				err := op(rpc, keys[i])
				latencies[i] = time.Since(sent)
				done()
				if err != nil {
					stop(fmt.Errorf("request %d failed: %w", i, err))
					return
				}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	if err := context.Cause(run); err != nil {
		return 0, 0, 0, 0, err
	}
	slices.Sort(latencies)
	percentile := func(p int) time.Duration { return latencies[(len(latencies)*p+99)/100-1] }
	return percentile(50), percentile(95), percentile(99), float64(len(keys)) / elapsed.Seconds(), nil
}
