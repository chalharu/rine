package e2e

import (
	"os"
	"os/exec"
	"testing"
	"time"
)

// Budget parsing needs no server: defaults, custom values, and rejections
// are all exercised here so the branches stay covered without a database.
func TestPerfBudgetsFromEnv(t *testing.T) {
	t.Setenv("ETCD_PERF_MAX_P99", "")
	t.Setenv("ETCD_PERF_MIN_OPS_PER_SEC", "")
	t.Setenv("ETCD_PERF_PHASE_TIMEOUT", "")
	t.Setenv("ETCD_PERF_OP_TIMEOUT", "")

	b := perfBudgetsFromEnv(t)
	if b.phaseTimeout != time.Minute || b.opTimeout != 5*time.Second {
		t.Fatalf("defaults: got phase=%v op=%v", b.phaseTimeout, b.opTimeout)
	}
	if b.maxP99 != 0 || b.minRate != 0 {
		t.Fatalf("unset budgets must stay zero, got %+v", b)
	}

	t.Setenv("ETCD_PERF_MAX_P99", "50ms")
	t.Setenv("ETCD_PERF_MIN_OPS_PER_SEC", "200")
	t.Setenv("ETCD_PERF_PHASE_TIMEOUT", "10m")
	t.Setenv("ETCD_PERF_OP_TIMEOUT", "30s")
	b = perfBudgetsFromEnv(t)
	if b.maxP99 != 50*time.Millisecond || b.minRate != 200 {
		t.Fatalf("custom budgets not parsed: %+v", b)
	}
	if b.phaseTimeout != 10*time.Minute || b.opTimeout != 30*time.Second {
		t.Fatalf("custom timeouts not parsed: %+v", b)
	}

	d := durationFromEnv(t, "probe", "", time.Second)
	if d != time.Second {
		t.Fatalf("fallback not honored: %v", d)
	}
	d = durationFromEnv(t, "probe", "250ms", time.Second)
	if d != 250*time.Millisecond {
		t.Fatalf("value not parsed: %v", d)
	}
}

// Invalid values are fatal, so they run in a child test binary and assert
// the non-zero exit instead of killing this test's process.
func TestPerfBudgetsFromEnvInvalid(t *testing.T) {
	if os.Getenv("PERF_BUDGET_CHILD") == "1" {
		t.Setenv("ETCD_PERF_PHASE_TIMEOUT", "bogus")
		perfBudgetsFromEnv(t)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestPerfBudgetsFromEnvInvalid")
	cmd.Env = append(os.Environ(), "PERF_BUDGET_CHILD=1")
	if err := cmd.Run(); err == nil {
		t.Fatal("expected child to fail on invalid duration")
	}
}
