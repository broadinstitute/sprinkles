package monitor

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTaskRecovery_ExpiredWorkerTasksReset(t *testing.T) {
	w := newWorld()

	w.Workers.Add(&Worker{
		WorkerID:        "w1",
		WorkpoolID:      "pool-1",
		Status:          "started",
		HeartbeatExpiry: epoch.Add(-1 * time.Second), // already expired
	})
	w.Tasks.Add(&Task{TaskID: "t1", WorkpoolID: "pool-1", Status: TaskStatusClaimed, OwningWorkerID: "w1"})
	w.Tasks.Add(&Task{TaskID: "t2", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "w1"})
	w.Tasks.Add(&Task{TaskID: "t3", WorkpoolID: "pool-1", Status: TaskStatusWriting, OwningWorkerID: "w1"})

	err := w.A.runRequeueOrphanedTasks(context.Background())
	require.NoError(t, err)

	for _, id := range []string{"t1", "t2", "t3"} {
		assert.Equal(t, TaskStatusPending, w.Tasks.MustGet(id).Status, "task %s should be pending", id)
		assert.Empty(t, w.Tasks.MustGet(id).OwningWorkerID, "task %s should have no owner", id)
	}
}

func TestTaskRecovery_ExpiredWorker_MarkedZombieAndIncidentRecorded(t *testing.T) {
	w := newWorld()

	w.Workers.Add(&Worker{
		WorkerID:        "w1",
		WorkpoolID:      "pool-1",
		Status:          "started",
		HeartbeatExpiry: epoch.Add(-1 * time.Second), // already expired
	})

	err := w.A.runRequeueOrphanedTasks(context.Background())
	require.NoError(t, err)

	// A crashed/unresponsive worker is distinct from one that shut down
	// cleanly — "zombie", not "stopped".
	assert.Equal(t, "zombie", w.Workers.MustGet("w1").Status)
	require.Len(t, w.Events.WorkpoolIncidents, 1)
	assert.Equal(t, "pool-1", w.Events.WorkpoolIncidents[0].WorkpoolID)
	assert.Equal(t, IncidentTypeZombie, w.Events.WorkpoolIncidents[0].IncidentType)

	require.Len(t, w.Events.WorkerStopped, 1)
	assert.Equal(t, "w1", w.Events.WorkerStopped[0].WorkerID)
	assert.Equal(t, "pool-1", w.Events.WorkerStopped[0].WorkpoolID)
	assert.False(t, w.Events.WorkerStopped[0].CleanlyTerminated)
}

func TestTaskRecovery_ExpiredWorkerNoTasks_NoChange(t *testing.T) {
	w := newWorld()

	w.Workers.Add(&Worker{
		WorkerID:        "w1",
		WorkpoolID:      "pool-1",
		Status:          "started",
		HeartbeatExpiry: epoch.Add(-1 * time.Second),
	})

	err := w.A.runRequeueOrphanedTasks(context.Background())
	require.NoError(t, err)
	// Nothing to assert — just no crash.
}

func TestTaskRecovery_UnexpiredWorker_NoChange(t *testing.T) {
	w := newWorld()

	w.Workers.Add(&Worker{
		WorkerID:        "w1",
		WorkpoolID:      "pool-1",
		HeartbeatExpiry: epoch.Add(10 * time.Minute), // well in the future
	})
	w.Tasks.Add(&Task{TaskID: "t1", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "w1"})

	err := w.A.runRequeueOrphanedTasks(context.Background())
	require.NoError(t, err)
	assert.Equal(t, TaskStatusRunning, w.Tasks.MustGet("t1").Status)
}

func TestTaskRecovery_MixedWorkers_OnlyExpiredWorkerAffected(t *testing.T) {
	w := newWorld()

	// Expired worker with a task.
	w.Workers.Add(&Worker{
		WorkerID:        "expired",
		WorkpoolID:      "pool-1",
		Status:          "started",
		HeartbeatExpiry: epoch.Add(-1 * time.Second),
	})
	w.Tasks.Add(&Task{TaskID: "t-expired", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "expired"})

	// Healthy worker with a task.
	w.Workers.Add(&Worker{
		WorkerID:        "healthy",
		WorkpoolID:      "pool-1",
		HeartbeatExpiry: epoch.Add(10 * time.Minute),
	})
	w.Tasks.Add(&Task{TaskID: "t-healthy", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "healthy"})

	err := w.A.runRequeueOrphanedTasks(context.Background())
	require.NoError(t, err)

	assert.Equal(t, TaskStatusPending, w.Tasks.MustGet("t-expired").Status)
	assert.Equal(t, TaskStatusRunning, w.Tasks.MustGet("t-healthy").Status)
}

// heartbeatRaceWorkerStore simulates the worker heartbeating between
// ListExpired and MarkZombie: ListExpired still returns the worker, but by the
// time MarkZombie runs its heartbeat is fresh, so it is not marked.
type heartbeatRaceWorkerStore struct {
	*FakeWorkerStore
}

func (s heartbeatRaceWorkerStore) MarkZombie(ctx context.Context, workerID string, now time.Time) (bool, error) {
	return s.FakeWorkerStore.MarkZombie(ctx, workerID, now.Add(-time.Hour))
}

func TestTaskRecovery_WorkerHeartbeatsBeforeMarked_TasksLeftAlone(t *testing.T) {
	w := newWorld()
	w.Workers.Add(&Worker{
		WorkerID:        "w1",
		WorkpoolID:      "pool-1",
		Status:          "started",
		HeartbeatExpiry: epoch.Add(-1 * time.Second),
	})
	w.Tasks.Add(&Task{TaskID: "t1", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "w1"})
	w.A.workers = heartbeatRaceWorkerStore{w.Workers}

	require.NoError(t, w.A.runRequeueOrphanedTasks(context.Background()))

	assert.Equal(t, "started", w.Workers.MustGet("w1").Status)
	assert.Equal(t, TaskStatusRunning, w.Tasks.MustGet("t1").Status)
	assert.Equal(t, "w1", w.Tasks.MustGet("t1").OwningWorkerID)
	assert.Empty(t, w.Events.WorkpoolIncidents)
	assert.Empty(t, w.Events.WorkerStopped)
}

// taskChangesAfterListStore simulates the task changing between ListByWorker
// and ResetToPending — e.g. the worker finishes it — by applying mutate to
// every listed task right after listing.
type taskChangesAfterListStore struct {
	*FakeTaskStore
	mutate func(*Task)
}

func (s taskChangesAfterListStore) ListByWorker(ctx context.Context, workerID string, statuses []TaskStatus) ([]*Task, error) {
	tasks, err := s.FakeTaskStore.ListByWorker(ctx, workerID, statuses)
	s.FakeTaskStore.mu.Lock()
	for _, t := range tasks {
		s.mutate(s.FakeTaskStore.tasks[t.TaskID])
	}
	s.FakeTaskStore.mu.Unlock()
	return tasks, err
}

func TestTaskRecovery_TaskCompletedAfterListing_NotResurrected(t *testing.T) {
	w := newWorld()
	w.Workers.Add(&Worker{
		WorkerID:        "w1",
		WorkpoolID:      "pool-1",
		Status:          "started",
		HeartbeatExpiry: epoch.Add(-1 * time.Second),
	})
	w.Tasks.Add(&Task{TaskID: "t1", WorkpoolID: "pool-1", Status: TaskStatusWriting, OwningWorkerID: "w1"})
	w.A.tasks = taskChangesAfterListStore{w.Tasks, func(t *Task) {
		t.Status = TaskStatus("success")
		t.OwningWorkerID = ""
	}}

	require.NoError(t, w.A.runRequeueOrphanedTasks(context.Background()))

	assert.Equal(t, TaskStatus("success"), w.Tasks.MustGet("t1").Status)
}

func TestTaskRecovery_TaskReclaimedAfterListing_NotReset(t *testing.T) {
	w := newWorld()
	w.Workers.Add(&Worker{
		WorkerID:        "w1",
		WorkpoolID:      "pool-1",
		Status:          "started",
		HeartbeatExpiry: epoch.Add(-1 * time.Second),
	})
	w.Tasks.Add(&Task{TaskID: "t1", WorkpoolID: "pool-1", Status: TaskStatusClaimed, OwningWorkerID: "w1"})
	w.A.tasks = taskChangesAfterListStore{w.Tasks, func(t *Task) {
		t.OwningWorkerID = "w2" // same status, different owner
	}}

	require.NoError(t, w.A.runRequeueOrphanedTasks(context.Background()))

	assert.Equal(t, TaskStatusClaimed, w.Tasks.MustGet("t1").Status)
	assert.Equal(t, "w2", w.Tasks.MustGet("t1").OwningWorkerID)
}

func TestTaskRecovery_PendingTaskNotReset(t *testing.T) {
	w := newWorld()

	// Expired worker, but its task is already pending (no owning worker).
	w.Workers.Add(&Worker{
		WorkerID:        "w1",
		WorkpoolID:      "pool-1",
		Status:          "started",
		HeartbeatExpiry: epoch.Add(-1 * time.Second),
	})
	// A pending task not owned by the expired worker.
	w.Tasks.Add(&Task{TaskID: "t1", WorkpoolID: "pool-1", Status: TaskStatusPending, OwningWorkerID: ""})

	err := w.A.runRequeueOrphanedTasks(context.Background())
	require.NoError(t, err)
	// t1 has no owner, so it won't be returned by ListByWorker and won't be touched.
	assert.Equal(t, TaskStatusPending, w.Tasks.MustGet("t1").Status)
}
