package engine

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"freud/internal/db"
	"freud/internal/runner"
	"freud/internal/workflow"
)

type blockingRunner struct {
	started  chan struct{}
	canceled atomic.Bool
}

func (b *blockingRunner) RunTask(ctx context.Context, _ string, _ string, _ workflow.Task) (*runner.Result, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	b.canceled.Store(true)
	return &runner.Result{ExitCode: -1}, ctx.Err()
}

func TestAsyncSubflowCanceledOnShutdownContext(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	childYAML := `name: async-child
tasks:
  - id: wait_forever
    runtime: python
    script: "print('hi')"
`
	if err := os.WriteFile(filepath.Join(flowsDir, "child.yaml"), []byte(childYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmp, "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	br := &blockingRunner{started: make(chan struct{}, 1)}
	eng := New(store, br, filepath.Join(tmp, "ws"))
	eng.SetFlowsDir(flowsDir)
	eng.SetOutput(io.Discard, io.Discard)

	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
	eng.SetShutdownContext(shutdownCtx)

	waitFalse := false
	parentWF := &workflow.Workflow{
		Name: "parent",
		Tasks: []workflow.Task{
			{ID: "kickoff", Flow: "async-child", Wait: &waitFalse},
		},
	}

	if _, err := eng.Run(context.Background(), parentWF); err != nil {
		shutdownCancel()
		t.Fatalf("parent run failed: %v", err)
	}

	select {
	case <-br.started:
	case <-time.After(2 * time.Second):
		shutdownCancel()
		t.Fatal("async subflow did not start")
	}

	shutdownCancel()
	done := make(chan struct{})
	go func() {
		eng.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("eng.Wait() did not finish after shutdown context cancel")
	}

	if !br.canceled.Load() {
		t.Fatal("expected async subflow task context to be canceled on shutdown")
	}
}
