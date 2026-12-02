package monitor

import (
	"context"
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
