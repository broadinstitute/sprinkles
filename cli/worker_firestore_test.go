package sprinkles

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
)

// startTestFirestore starts a Firestore emulator for this test and
// returns a client for it. Skips if gcloud isn't on PATH.
func startTestFirestore(t *testing.T) *firestore.Client {
	t.Helper()
	if _, err := exec.LookPath("gcloud"); err != nil {
		t.Skip("gcloud not found on PATH; skipping emulator test")
	}
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()

	cmd := exec.Command("gcloud", "beta", "emulators", "firestore", "start",
		"--host-port="+addr, "--database-mode=firestore-native")
	// gcloud launches the emulator as a child (a JVM). Run the whole thing in
	// its own process group and kill the group on cleanup; killing only the
	// gcloud process would leave the JVM running after the test.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting Firestore emulator: %v", err)
	}
	t.Cleanup(func() {
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) //nolint:errcheck
		cmd.Wait()                                      //nolint:errcheck
	})
	deadline := time.Now().Add(30 * time.Second)
	for {
		if conn, err := net.Dial("tcp", addr); err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Firestore emulator did not come up on %s", addr)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Setenv("FIRESTORE_EMULATOR_HOST", addr)

	client, err := firestore.NewClientWithDatabase(context.Background(), "test-project", "sprinkles")
	if err != nil {
		t.Fatalf("creating Firestore client: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func TestHeartbeatOnce(t *testing.T) {
	fs := startTestFirestore(t)
	ctx := context.Background()

	for _, tc := range []struct {
		status    string
		wantAlive bool
	}{
		{"started", true},
		{"zombie", false},
		{"stopped", false},
	} {
		t.Run(tc.status, func(t *testing.T) {
			oldExpiry := time.Now().Add(-time.Minute).UTC().Truncate(time.Microsecond)
			doc := fs.Collection(workerCollection).Doc(fmt.Sprintf("w-%s-%d", tc.status, time.Now().UnixNano()))
			if _, err := doc.Set(ctx, WorkerRecord{
				WorkerID:        doc.ID,
				Status:          tc.status,
				HeartbeatExpiry: oldExpiry,
			}); err != nil {
				t.Fatal(err)
			}

			alive, err := heartbeatOnce(ctx, fs, doc)
			if err != nil {
				t.Fatalf("heartbeatOnce: %v", err)
			}
			if alive != tc.wantAlive {
				t.Errorf("alive: want %v, got %v", tc.wantAlive, alive)
			}

			snap, err := doc.Get(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var after WorkerRecord
			if err := snap.DataTo(&after); err != nil {
				t.Fatal(err)
			}
			if after.Status != tc.status {
				t.Errorf("status changed: want %s, got %s", tc.status, after.Status)
			}
			extended := after.HeartbeatExpiry.After(time.Now())
			if extended != tc.wantAlive {
				t.Errorf("heartbeat_expiry extended: want %v, got %v (expiry %v)", tc.wantAlive, extended, after.HeartbeatExpiry)
			}
		})
	}
}

func TestTaskQueue_WorkerWritesRequireOwnership(t *testing.T) {
	fs := startTestFirestore(t)
	ctx := context.Background()
	q := NewFirestoreTaskQueue(fs, newNoopEventPublisher())

	newTask := func(status, owner string) string {
		id := fmt.Sprintf("t-%d", time.Now().UnixNano())
		if _, err := fs.Collection(taskCollection).Doc(id).Set(ctx, Task{
			TaskID: id, JobID: "j1", Status: status, OwningWorkerID: owner,
		}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	get := func(id string) Task {
		snap, err := fs.Collection(taskCollection).Doc(id).Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var task Task
		if err := snap.DataTo(&task); err != nil {
			t.Fatal(err)
		}
		return task
	}
	requireNotOwned := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrTaskNotOwned) {
			t.Errorf("%s: want ErrTaskNotOwned, got %v", what, err)
		}
	}

	id := newTask(StatusClaimed, "w1")

	// Another worker can't touch it.
	requireNotOwned("UpdateState by w2", q.UpdateState(ctx, id, "w2", StatusClaimed, StatusRunning))
	requireNotOwned("RecordResourceUsage by w2", q.RecordResourceUsage(ctx, id, "w2", &ResourceUsage{}))
	requireNotOwned("RecordFailed by w2", q.RecordFailed(ctx, id, "w2", "boom"))
	requireNotOwned("RecordError by w2", q.RecordError(ctx, id, "w2", 1))
	requireNotOwned("RecordKilled by w2", q.RecordKilled(ctx, id, "w2"))
	requireNotOwned("RecordPriorResultSuccess by w2", q.RecordPriorResultSuccess(ctx, id, "w2"))
	if got := get(id); got.Status != StatusClaimed || got.OwningWorkerID != "w1" {
		t.Fatalf("after rejected writes: want claimed/w1, got %s/%s", got.Status, got.OwningWorkerID)
	}

	// The owner can.
	if err := q.UpdateState(ctx, id, "w1", StatusClaimed, StatusRunning); err != nil {
		t.Fatalf("UpdateState by owner: %v", err)
	}
	if err := q.RecordResourceUsage(ctx, id, "w1", &ResourceUsage{ElapsedSeconds: 1}); err != nil {
		t.Fatalf("RecordResourceUsage by owner: %v", err)
	}
	if err := q.RecordError(ctx, id, "w1", 3); err != nil {
		t.Fatalf("RecordError by owner: %v", err)
	}
	if got := get(id); got.Status != StatusError || got.OwningWorkerID != "" || got.ExitCode != 3 {
		t.Fatalf("after RecordError: got status=%s owner=%q exit=%d", got.Status, got.OwningWorkerID, got.ExitCode)
	}

	// Once finished, not even the former owner can change it.
	requireNotOwned("RecordFailed after finish", q.RecordFailed(ctx, id, "w1", "late"))
	if got := get(id); got.Status != StatusError {
		t.Errorf("after late write: want error, got %s", got.Status)
	}

	// The task was reset to pending by task recovery: the old owner's late
	// write is rejected and the task stays pending.
	reset := newTask(StatusPending, "")
	requireNotOwned("UpdateState on reset task", q.UpdateState(ctx, reset, "w1", StatusRunning, StatusWriting))
	if got := get(reset); got.Status != StatusPending {
		t.Errorf("reset task: want pending, got %s", got.Status)
	}

	// RecordKilled with no worker (the kill CLI) only kills pending tasks.
	if err := q.RecordKilled(ctx, reset, ""); err != nil {
		t.Fatalf("RecordKilled(pending, CLI): %v", err)
	}
	if got := get(reset); got.Status != StatusKilled {
		t.Errorf("killed task: want killed, got %s", got.Status)
	}
	running := newTask(StatusRunning, "w1")
	if err := q.RecordKilled(ctx, running, ""); err == nil {
		t.Errorf("RecordKilled(running, CLI): want error, got nil")
	}
	if got := get(running); got.Status != StatusRunning {
		t.Errorf("running task after CLI kill: want running, got %s", got.Status)
	}
}
