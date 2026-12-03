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

// When a pool goes from live workers in its last summary to none, any task
// still claimed/running/writing can't really be running: it's killed.
func TestWorkPoolSummary_PoolEmptied_ActiveTasksKilled(t *testing.T) {
	w := newWorld()
	w.Pools.AddActive(defaultPool("pool-1"))
	w.Workers.Add(&Worker{WorkerID: "w1", WorkpoolID: "pool-1", Status: "started"})
	w.Tasks.Add(&Task{TaskID: "t-running", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "w1"})
	w.Tasks.Add(&Task{TaskID: "t-unowned", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusClaimed})
	w.Tasks.Add(&Task{TaskID: "t-pending", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusPending})
	w.Tasks.Add(&Task{TaskID: "t-other-pool", JobID: "j2", WorkpoolID: "pool-2", Status: TaskStatusRunning})

	// First poll: a live worker, so nothing is touched.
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
	s, err := w.WorkPoolSummaries.Get(context.Background(), "pool-1")
	require.NoError(t, err)
	counts := map[string]int{}
	for _, c := range s.Tasks {
		counts[c.State] = c.Count
	}
	assert.Equal(t, map[string]int{"killed": 2, "pending": 1}, counts)

	// Each kill is reported in the monitor log shown in the UI.
	var warnings []string
	for _, e := range w.A.ErrorLog().Entries() {
		if strings.Contains(e.Message, "has no live workers") {
			warnings = append(warnings, e.Message)
		}
	}
	require.Len(t, warnings, 2)
	assert.Contains(t, strings.Join(warnings, "\n"), "t-running")
	assert.Contains(t, strings.Join(warnings, "\n"), "t-unowned")
}

// Only the transition triggers it: a pool that already had no live workers
// last time is left alone (no repeated scanning every poll).
func TestWorkPoolSummary_PoolAlreadyEmpty_NotReconciled(t *testing.T) {
	w := newWorld()
	w.Pools.AddActive(defaultPool("pool-1"))
	w.Workers.Add(&Worker{WorkerID: "w1", WorkpoolID: "pool-1", Status: "stopped"})
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "j1", WorkpoolID: "pool-1", Status: TaskStatusRunning, OwningWorkerID: "w1"})

	require.NoError(t, w.A.RunWorkPoolSummaryPoll(context.Background()))
	require.NoError(t, w.A.RunWorkPoolSummaryPoll(context.Background()))

	assert.Equal(t, TaskStatusRunning, w.Tasks.MustGet("t1").Status)
}
