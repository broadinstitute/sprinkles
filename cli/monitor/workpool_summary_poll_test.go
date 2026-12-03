package monitor

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A batch stays Started until its last VM finishes, so VMs whose workers have
// already exited must not count toward expected workers; otherwise the
// dashboard shows them as pending (expected - started) indefinitely.
func TestWorkPoolSummary_ExpectedWorkersExcludeExited(t *testing.T) {
	w := newWorld()
	pool := defaultPool("pool-1")
	w.Pools.AddActive(pool)

	w.Batches.Add(&BatchAPIRequest{
		BatchID:         "preempt-batch",
		WorkpoolID:      "pool-1",
		Preemptible:     true,
		ExpectedVMCount: 10,
		ExitedVMCount:   7,
		Status:          BatchStatusStarted,
	})
	w.Batches.Add(&BatchAPIRequest{
		BatchID:         "ondemand-batch",
		WorkpoolID:      "pool-1",
		ExpectedVMCount: 2,
		ExitedVMCount:   1,
		Status:          BatchStatusStarted,
	})
	// A finished batch contributes nothing, regardless of its counts.
	w.Batches.Add(&BatchAPIRequest{
		BatchID:         "done-batch",
		WorkpoolID:      "pool-1",
		ExpectedVMCount: 5,
		ExitedVMCount:   0,
		Status:          BatchStatusCompleted,
	})

	err := w.A.RunWorkPoolSummaryPoll(context.Background())
	require.NoError(t, err)
	require.Len(t, w.WorkPoolSummaries.Summaries, 1)
	s := w.WorkPoolSummaries.Summaries[0]
	assert.Equal(t, 3, s.ExpectedPreemptibleWorkers)
	assert.Equal(t, 1, s.ExpectedNonpreemptibleWorkers)
}

// With no live workers, any task still claimed/running/writing can't really
// be running: it's killed. Pending tasks and other pools are untouched.
func TestWorkPoolSummary_NoLiveWorkers_ActiveTasksKilled(t *testing.T) {
	w := newWorld()
	w.Pools.AddActive(defaultPool("pool-1"))
	w.Workers.Add(&Worker{WorkerID: "w1", WorkpoolID: "pool-1", Status: "started"})
	w.Tasks.Add(&Task{TaskID: "t-running", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "w1"})
	w.Tasks.Add(&Task{TaskID: "t-unowned", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusClaimed})
	w.Tasks.Add(&Task{TaskID: "t-pending", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusPending})
	w.Tasks.Add(&Task{TaskID: "t-other-pool", JobID: "j2", WorkpoolID: "pool-2", Status: TaskStatusRunning})

	// A live worker: nothing is touched.
	require.NoError(t, w.A.RunWorkPoolSummaryPoll(context.Background()))
	assert.Equal(t, TaskStatusRunning, w.Tasks.MustGet("t-running").Status)
	assert.Equal(t, TaskStatusClaimed, w.Tasks.MustGet("t-unowned").Status)

	// The worker dies without its task being cleaned up.
	w.Workers.Add(&Worker{WorkerID: "w1", WorkpoolID: "pool-1", Status: "zombie"})
	require.NoError(t, w.A.RunWorkPoolSummaryPoll(context.Background()))

	assert.Equal(t, TaskStatus("killed"), w.Tasks.MustGet("t-running").Status)
	assert.Empty(t, w.Tasks.MustGet("t-running").OwningWorkerID)
	assert.Equal(t, TaskStatus("killed"), w.Tasks.MustGet("t-unowned").Status)
	assert.Equal(t, TaskStatusPending, w.Tasks.MustGet("t-pending").Status)
	assert.Equal(t, TaskStatusRunning, w.Tasks.MustGet("t-other-pool").Status)

	// The summary written in the same pass already reflects the kills.
	require.Len(t, w.WorkPoolSummaries.Summaries, 1)
	counts := map[string]int{}
	for _, c := range w.WorkPoolSummaries.Summaries[0].Tasks {
		counts[c.State] = c.Count
	}
	assert.Equal(t, map[string]int{"killed": 2, "pending": 1}, counts)

	// Each kill is reported in the monitor log shown in the UI.
	var warnings []string
	for _, e := range w.A.ErrorLog().Entries() {
		if strings.Contains(e.Message, "has no live workers but task") {
			warnings = append(warnings, e.Message)
		}
	}
	require.Len(t, warnings, 2)
	assert.Contains(t, strings.Join(warnings, "\n"), "t-running")
	assert.Contains(t, strings.Join(warnings, "\n"), "t-unowned")
}

// A pool that already had no live workers (no transition) is cleaned up too —
// e.g. a task stuck "running" from before, or a pool terminated after its
// workers were gone.
func TestWorkPoolSummary_AlreadyNoWorkers_ActiveTasksKilled(t *testing.T) {
	w := newWorld()
	w.Pools.AddActive(defaultPool("pool-1"))
	w.Workers.Add(&Worker{WorkerID: "w1", WorkpoolID: "pool-1", Status: "stopped"})
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "w1"})

	require.NoError(t, w.A.RunWorkPoolSummaryPoll(context.Background()))

	assert.Equal(t, TaskStatus("killed"), w.Tasks.MustGet("t1").Status)
}

// workerRegistersDuringListStore simulates a new worker registering and
// claiming a task after the poll listed workers (and saw none) but before it
// listed the active tasks — e.g. a pool starting up from zero.
type workerRegistersDuringListStore struct {
	*FakeTaskStore
	workers *FakeWorkerStore
}

func (s workerRegistersDuringListStore) ListActiveByWorkpool(ctx context.Context, workpoolID string) ([]*Task, error) {
	s.workers.Add(&Worker{WorkerID: "w-new", WorkpoolID: workpoolID, Status: "started"})
	s.FakeTaskStore.Add(&Task{TaskID: "t-new", JobID: "j1", WorkpoolID: workpoolID, Status: TaskStatusClaimed, OwningWorkerID: "w-new"})
	return s.FakeTaskStore.ListActiveByWorkpool(ctx, workpoolID)
}

func TestWorkPoolSummary_WorkerAppearsDuringCheck_NothingKilled(t *testing.T) {
	w := newWorld()
	w.Pools.AddActive(defaultPool("pool-1"))
	w.Tasks.Add(&Task{TaskID: "t-old", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "w-dead"})
	w.A.tasks = workerRegistersDuringListStore{w.Tasks, w.Workers}

	require.NoError(t, w.A.RunWorkPoolSummaryPoll(context.Background()))

	// The pass is skipped entirely; the next poll re-evaluates.
	assert.Equal(t, TaskStatusClaimed, w.Tasks.MustGet("t-new").Status)
	assert.Equal(t, "w-new", w.Tasks.MustGet("t-new").OwningWorkerID)
	assert.Equal(t, TaskStatusRunning, w.Tasks.MustGet("t-old").Status)
}

// Healthy pools pay nothing extra: with no active tasks the active-task list
// is never queried, even with zero workers.
type failingActiveListStore struct{ *FakeTaskStore }

func (s failingActiveListStore) ListActiveByWorkpool(context.Context, string) ([]*Task, error) {
	panic("ListActiveByWorkpool should not be called")
}

func TestWorkPoolSummary_NoWorkersNoActiveTasks_NoQuery(t *testing.T) {
	w := newWorld()
	w.Pools.AddActive(defaultPool("pool-1"))
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusPending})
	w.A.tasks = failingActiveListStore{w.Tasks}

	require.NoError(t, w.A.RunWorkPoolSummaryPoll(context.Background()))
	assert.Equal(t, TaskStatusPending, w.Tasks.MustGet("t1").Status)
}
