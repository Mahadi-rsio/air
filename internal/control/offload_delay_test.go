package control

import (
	"context"
	"testing"
	"time"
)

func TestDelayedColdOffload_CancelledOnWake(t *testing.T) {
	cp := &ControlPlane{}
	cp.SetOffloadDelay(150 * time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize queue structures without requiring a live metadata DB.
	cp.coldMu.Lock()
	cp.coldQueueStarted = true
	cp.coldPending = make(map[string]bool)
	cp.coldTimers = make(map[string]*time.Timer)
	cp.coldQueueCh = make(chan coldOffloadJob, 8)
	cp.coldMu.Unlock()

	cp.enqueueColdOffloadJob(coldOffloadJob{tenantID: "t_delayed_1", generation: "g1", opID: "op1", seq: 1})

	// Immediately after enqueue, the job must NOT be in coldQueueCh yet (grace window active).
	select {
	case job := <-cp.coldQueueCh:
		t.Fatalf("expected offload to be delayed, but received immediately: %+v", job)
	default:
	}

	// Simulate WakeTenant cancelling the pending delayed offload before the timer fires.
	cp.cancelActiveOffload("t_delayed_1")

	select {
	case job := <-cp.coldQueueCh:
		t.Fatalf("cancelled offload should never be dispatched, got: %+v", job)
	case <-time.After(220 * time.Millisecond):
		// Expected: timer was cancelled cleanly.
	}

	// Now verify that when NOT cancelled, the job is dispatched after the delay.
	cp.enqueueColdOffloadJob(coldOffloadJob{tenantID: "t_delayed_2", generation: "g2", opID: "op2", seq: 2})
	select {
	case job := <-cp.coldQueueCh:
		if job.tenantID != "t_delayed_2" {
			t.Fatalf("unexpected job: %+v", job)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("expected delayed offload job to be dispatched after grace window")
	}
	_ = ctx
}
