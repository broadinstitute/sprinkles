package sprinkles

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestTaskLastUpdatedIsServerStamped enforces the Tasks last_updated invariant
// (docs/design/datamodel.md): every write to a task, creation or update,
// leaves last_updated set to a fresh Firestore server timestamp.
func TestTaskLastUpdatedIsServerStamped(t *testing.T) {
	fs := startTestFirestore(t)
	ctx := context.Background()
	q := NewFirestoreTaskQueue(fs, newNoopEventPublisher())

	lastUpdated := func(id string) time.Time {
		t.Helper()
		snap, err := fs.Collection(taskCollection).Doc(id).Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var task Task
		if err := snap.DataTo(&task); err != nil {
			t.Fatal(err)
		}
		return task.LastUpdated
	}
	// advances checks that op moved last_updated forward. The first call also
	// checks creation stamped it at all.
	prev := map[string]time.Time{}
	check := func(what, id string) {
		t.Helper()
		got := lastUpdated(id)
		if got.IsZero() {
			t.Errorf("%s: last_updated is zero", what)
		} else if !got.After(prev[id]) {
			t.Errorf("%s: last_updated %v did not advance past %v", what, got, prev[id])
		}
		if d := time.Since(got); d < -time.Minute || d > time.Minute {
			t.Errorf("%s: last_updated %v is far from now", what, got)
		}
		prev[id] = got
	}
	create := func(status, owner string) string {
		t.Helper()
		id := fmt.Sprintf("t-%d", time.Now().UnixNano())
		// LastUpdated deliberately left zero, as every creation path does.
		if _, err := fs.Collection(taskCollection).Doc(id).Set(ctx, Task{
			TaskID: id, JobID: "j1", WorkpoolID: "wp", Status: status, OwningWorkerID: owner,
		}); err != nil {
			t.Fatal(err)
		}
		check("create", id)
		return id
	}

	id := create(StatusClaimed, "w1")
	for _, step := range []struct {
		name string
		op   func() error
	}{
		{"UpdateState", func() error { return q.UpdateState(ctx, id, "w1", StatusClaimed, StatusRunning) }},
		{"RecordResourceUsage", func() error { return q.RecordResourceUsage(ctx, id, "w1", &ResourceUsage{ElapsedSeconds: 1}) }},
		{"RecordError", func() error { return q.RecordError(ctx, id, "w1", 2) }},
	} {
		time.Sleep(5 * time.Millisecond)
		if err := step.op(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		check(step.name, id)
	}

	for _, step := range []struct {
		name string
		op   func(id string) error
	}{
		{"RecordFailed", func(id string) error { return q.RecordFailed(ctx, id, "w1", "boom") }},
		{"RecordPriorResultSuccess", func(id string) error { return q.RecordPriorResultSuccess(ctx, id, "w1") }},
		{"RecordKilled", func(id string) error { return q.RecordKilled(ctx, id, "w1") }},
	} {
		id := create(StatusClaimed, "w1")
		time.Sleep(5 * time.Millisecond)
		if err := step.op(id); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		check(step.name, id)
	}

	// ClaimTask re-Sets the whole document it read; it must restamp.
	pending := create(StatusPending, "")
	time.Sleep(5 * time.Millisecond)
	claimed, err := q.ClaimTask(ctx, "j1", "w2")
	if err != nil || claimed == nil {
		t.Fatalf("ClaimTask: %v, %v", claimed, err)
	}
	check("ClaimTask", claimed.TaskID)
	_ = pending

	// Retry: ExtendTaskExpiry and ResetTasksToPending.
	time.Sleep(5 * time.Millisecond)
	if err := ExtendTaskExpiry(ctx, fs, "j1", time.Now().Add(48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	check("ExtendTaskExpiry", id)
	time.Sleep(5 * time.Millisecond)
	if n, err := ResetTasksToPending(ctx, fs, newNoopEventPublisher(), []*Task{{TaskID: id, JobID: "j1", Status: StatusError}}); err != nil || n != 1 {
		t.Fatalf("ResetTasksToPending: n=%d err=%v", n, err)
	}
	check("ResetTasksToPending", id)
}
