package ui

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"freud/internal/db"
	"freud/internal/workflow"
)

type fakeFlowRunner struct {
	startedCh chan string
	releaseCh chan struct{}

	mu     sync.Mutex
	counts map[string]int
	active atomic.Int32
	maxAct atomic.Int32
}

func newFakeFlowRunner() *fakeFlowRunner {
	return &fakeFlowRunner{
		startedCh: make(chan string, 10),
		releaseCh: make(chan struct{}),
		counts:    make(map[string]int),
	}
}

func (f *fakeFlowRunner) Run(_ context.Context, wf *workflow.Workflow) (string, error) {
	cur := f.active.Add(1)
	for {
		prev := f.maxAct.Load()
		if cur <= prev || f.maxAct.CompareAndSwap(prev, cur) {
			break
		}
	}

	f.mu.Lock()
	f.counts[wf.Name]++
	f.mu.Unlock()

	f.startedCh <- wf.Name
	<-f.releaseCh
	f.active.Add(-1)
	return "run-id", nil
}

func TestSchedulerRunsFlowsConcurrentlyAndPreventsSelfOverlap(t *testing.T) {
	flowsDir := t.TempDir()
	flowA := "name: flow-a\ncron: \"* * * * *\"\ntasks:\n  - id: t1\n    runtime: python\n    script: print(1)\n"
	flowB := "name: flow-b\ncron: \"* * * * *\"\ntasks:\n  - id: t1\n    runtime: js\n    script: console.log(1)\n"
	if err := os.WriteFile(filepath.Join(flowsDir, "a.yaml"), []byte(flowA), 0o644); err != nil {
		t.Fatalf("write a.yaml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(flowsDir, "b.yaml"), []byte(flowB), 0o644); err != nil {
		t.Fatalf("write b.yaml: %v", err)
	}

	runner := newFakeFlowRunner()
	sched := NewScheduler(runner, flowsDir)

	t0 := time.Date(2026, 11, 20, 16, 0, 5, 0, time.UTC)
	sched.tick(context.Background(), t0)

	// Both flow-a and flow-b should start concurrently without blocking each other.
	seen := make(map[string]bool)
	for i := 0; i < 2; i++ {
		select {
		case name := <-runner.startedCh:
			seen[name] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for concurrent scheduled flows to start")
		}
	}
	if !seen["flow-a"] || !seen["flow-b"] {
		t.Fatalf("expected both flow-a and flow-b to start, got %+v", seen)
	}
	if runner.maxAct.Load() != 2 {
		t.Fatalf("expected 2 flows running concurrently, got max active=%d", runner.maxAct.Load())
	}

	// Same minute tick again must not re-fire.
	sched.tick(context.Background(), t0.Add(20*time.Second))

	// Next minute tick while previous runs are STILL active must skip overlapping runs.
	sched.tick(context.Background(), t0.Add(time.Minute))

	close(runner.releaseCh)
	sched.Wait()

	runner.mu.Lock()
	defer runner.mu.Unlock()
	if runner.counts["flow-a"] != 1 || runner.counts["flow-b"] != 1 {
		t.Fatalf("expected each flow to run exactly once without overlap, got %+v", runner.counts)
	}
}

func TestSchedulerSkipsPausedFlows(t *testing.T) {
	flowsDir := t.TempDir()
	flowA := "name: flow-a\ncron: \"* * * * *\"\ntasks:\n  - id: t1\n    runtime: python\n    script: print(1)\n"
	flowB := "name: flow-b\ncron: \"* * * * *\"\ntasks:\n  - id: t1\n    runtime: js\n    script: console.log(1)\n"
	if err := os.WriteFile(filepath.Join(flowsDir, "a.yaml"), []byte(flowA), 0o644); err != nil {
		t.Fatalf("write a.yaml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(flowsDir, "b.yaml"), []byte(flowB), 0o644); err != nil {
		t.Fatalf("write b.yaml: %v", err)
	}

	store, err := db.Open(filepath.Join(t.TempDir(), "sched.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.SetFlowPaused(context.Background(), "a.yaml", true); err != nil {
		t.Fatalf("SetFlowPaused a.yaml: %v", err)
	}

	runner := newFakeFlowRunner()
	sched := NewScheduler(runner, flowsDir)
	sched.SetStore(store)

	// Minute 0: a.yaml is paused so only b.yaml should run.
	t0 := time.Date(2026, 11, 20, 16, 0, 5, 0, time.UTC)
	sched.tick(context.Background(), t0)
	select {
	case name := <-runner.startedCh:
		if name != "flow-b" {
			t.Fatalf("expected only flow-b while a.yaml paused, got %q", name)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for unpaused flow-b")
	}
	runner.releaseCh <- struct{}{}
	sched.Wait()

	// Resume a.yaml; on next minute both flow-a and flow-b run.
	if err := store.SetFlowPaused(context.Background(), "a.yaml", false); err != nil {
		t.Fatalf("SetFlowPaused false: %v", err)
	}
	sched.tick(context.Background(), t0.Add(time.Minute))
	close(runner.releaseCh)
	sched.Wait()

	runner.mu.Lock()
	defer runner.mu.Unlock()
	if runner.counts["flow-a"] != 1 || runner.counts["flow-b"] != 2 {
		t.Fatalf("expected flow-a=1 (after resume) and flow-b=2, got %+v", runner.counts)
	}

	// If DB store is closed/unavailable, scheduler must fail closed (skip tick rather than fire paused flows).
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	sched.SetOutput(os.Stdout, ioDiscard{})
	sched.tick(context.Background(), t0.Add(2*time.Minute))
	sched.Wait()
	if runner.counts["flow-a"] != 1 || runner.counts["flow-b"] != 2 {
		t.Fatalf("expected tick skipped when ListPausedFlows fails, got %+v", runner.counts)
	}
}

type ioDiscard struct{}

func (ioDiscard) Write(p []byte) (int, error) { return len(p), nil }

func TestSchedulerMultipleCronsTimezoneAndDST(t *testing.T) {
	dir := t.TempDir()
	// Two schedules in America/Los_Angeles plus overlapping */5 on 05:05.
	multiYAML := `name: multi-tz
timezone: America/Los_Angeles
cron:
  - "5 5 * * *"
  - "5 9 * * *"
  - "*/5 * * * *"
tasks:
  - id: s1
    runtime: python
    script: print(1)
`
	if err := os.WriteFile(filepath.Join(dir, "multi.yaml"), []byte(multiYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	// Fall-back DST flow: 01:30 occurs twice on 2026-11-01 (08:30Z PDT and 09:30Z PST).
	dstYAML := `name: dst-fallback
timezone: America/Los_Angeles
cron: "30 1 * * *"
tasks:
  - id: s1
    runtime: python
    script: print(1)
`
	if err := os.WriteFile(filepath.Join(dir, "dst.yaml"), []byte(dstYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	// Verify UTC 05:05 (which is 21:05 PST previous day) does NOT trigger a PST 05:05/09:05 flow.
	tzOnlyYAML := `name: tz-only
timezone: America/Los_Angeles
cron:
  - "5 5 * * *"
  - "5 9 * * *"
tasks:
  - id: s1
    runtime: python
    script: print(1)
`
	if err := os.WriteFile(filepath.Join(dir, "tzonly.yaml"), []byte(tzOnlyYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	runner := newFakeFlowRunner()
	close(runner.releaseCh)
	sched := NewScheduler(runner, dir)
	sched.SetOutput(ioDiscard{}, ioDiscard{})

	// 2026-01-15 05:05Z is 21:05 PST (prev day): must NOT trigger tz-only.
	sched.tick(context.Background(), time.Date(2026, 1, 15, 5, 5, 10, 0, time.UTC))
	sched.Wait()
	// 2026-01-15 13:05Z is 05:05 PST: multi-tz matches both "5 5 * * *" and "*/5 * * * *", must fire once.
	sched.tick(context.Background(), time.Date(2026, 1, 15, 13, 5, 10, 0, time.UTC))
	sched.Wait()
	// 2026-01-15 17:05Z is 09:05 PST: must fire a second time.
	sched.tick(context.Background(), time.Date(2026, 1, 15, 17, 5, 10, 0, time.UTC))
	sched.Wait()
	runner.mu.Lock()
	multiCount := runner.counts["multi-tz"]
	tzOnlyCount := runner.counts["tz-only"]
	runner.mu.Unlock()
	// 05:05Z matches multi-tz's */5 (1), 13:05Z matches 5 5 & */5 once (2), 17:05Z matches 5 9 & */5 once (3).
	if multiCount != 3 || tzOnlyCount != 2 {
		t.Fatalf("expected multi-tz=3 (deduplicated) and tz-only=2 (ignored 05:05Z), got multi=%d tz-only=%d", multiCount, tzOnlyCount)
	}

	// Fall-back DST repeated wall time: both 08:30Z (01:30 PDT) and 09:30Z (01:30 PST) must fire.
	sched.tick(context.Background(), time.Date(2026, 11, 1, 8, 30, 5, 0, time.UTC))
	sched.Wait()
	sched.tick(context.Background(), time.Date(2026, 11, 1, 9, 30, 5, 0, time.UTC))
	sched.Wait()
	runner.mu.Lock()
	dstCount := runner.counts["dst-fallback"]
	runner.mu.Unlock()
	if dstCount != 2 {
		t.Fatalf("expected dst-fallback=2 (both PDT and PST 01:30), got %d", dstCount)
	}
}
