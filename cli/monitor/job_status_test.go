package monitor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsTerminalJobStatus(t *testing.T) {
	terminal := []JobStatus{JobStatusSuccess, JobStatusError, JobStatusFailed, JobStatusKilled, JobStatusDeleted}
	nonTerminal := []JobStatus{JobStatusPending, JobStatusInProgress, JobStatusInProgressWithError, JobStatusInProgressWithFailure}
	for _, s := range terminal {
		assert.True(t, IsTerminalJobStatus(s), "%s should be terminal", s)
	}
	for _, s := range nonTerminal {
		assert.False(t, IsTerminalJobStatus(s), "%s should not be terminal", s)
	}
}

// Only a job that finished by itself can be deleted; deleted can't be deleted
// again, and anything still running must finish first.
func TestCanDeleteJob(t *testing.T) {
	for _, s := range []JobStatus{JobStatusSuccess, JobStatusError, JobStatusFailed, JobStatusKilled} {
		assert.True(t, CanDeleteJob(s), "%s may be deleted", s)
	}
	for _, s := range []JobStatus{JobStatusPending, JobStatusInProgress, JobStatusInProgressWithError, JobStatusInProgressWithFailure, JobStatusDeleted, ""} {
		assert.False(t, CanDeleteJob(s), "%q may not be deleted", s)
	}
}

// computeJobStatus derives state from task counts; deleted is only ever set
// explicitly, so it must never be a computed result.
func TestComputeJobStatus_NeverReturnsDeleted(t *testing.T) {
	for _, counts := range []map[string]int{
		{}, {"success": 3}, {"error": 1}, {"failed": 1}, {"killed": 1},
		{"pending": 1}, {"running": 1, "failed": 1}, {"pending": 2, "error": 1},
	} {
		assert.NotEqual(t, JobStatusDeleted, computeJobStatus(counts), "counts %v", counts)
	}
}

// recordingJobSummaries is an in-memory JobSummaryStore that records saves.
type recordingJobSummaries struct {
	byID  map[string]*JobSummary
	saves int
}

func (r *recordingJobSummaries) Create(_ context.Context, s *JobSummary) error {
	r.byID[s.JobID] = s
	return nil
}
func (r *recordingJobSummaries) Get(_ context.Context, id string) (*JobSummary, error) {
	return r.byID[id], nil
}
func (r *recordingJobSummaries) ListNonTerminal(context.Context) ([]*JobSummary, error) {
	var out []*JobSummary
	for _, s := range r.byID {
		if !IsTerminalJobStatus(s.State) {
			out = append(out, s)
		}
	}
	return out, nil
}
func (r *recordingJobSummaries) Save(_ context.Context, s *JobSummary) error {
	r.saves++
	r.byID[s.JobID] = s
	return nil
}
func (r *recordingJobSummaries) SaveHistory(context.Context, *JobSummaryHistory) error { return nil }

// A job_created event for a deleted job (e.g. a retry racing the delete) must
// not revive it, even though it has pending tasks.
func TestReviveJobSummary_DeletedJobStaysDeleted(t *testing.T) {
	w := newWorld()
	store := &recordingJobSummaries{byID: map[string]*JobSummary{
		"job-1": {JobID: "job-1", WorkpoolID: "pool-1", State: JobStatusDeleted},
	}}
	w.A.SetJobSummaryStore(store)
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "job-1", WorkpoolID: "pool-1", Status: TaskStatusPending})

	require.NoError(t, w.A.reviveJobSummary(context.Background(), "job-1"))

	assert.Equal(t, JobStatusDeleted, store.byID["job-1"].State)
	assert.Zero(t, store.saves, "a deleted summary must not be rewritten")
}

// Contrast: the same situation with a merely terminal job does revive it.
func TestReviveJobSummary_TerminalJobWithPendingTasksIsRevived(t *testing.T) {
	w := newWorld()
	store := &recordingJobSummaries{byID: map[string]*JobSummary{
		"job-1": {JobID: "job-1", WorkpoolID: "pool-1", State: JobStatusError},
	}}
	w.A.SetJobSummaryStore(store)
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "job-1", WorkpoolID: "pool-1", Status: TaskStatusPending})

	require.NoError(t, w.A.reviveJobSummary(context.Background(), "job-1"))

	assert.Equal(t, JobStatusPending, store.byID["job-1"].State)
}

// The regular poll never looks at deleted jobs (they aren't non-terminal),
// and updating one directly is a no-op.
func TestJobSummaryPoll_LeavesDeletedJobsAlone(t *testing.T) {
	w := newWorld()
	store := &recordingJobSummaries{byID: map[string]*JobSummary{
		"deleted": {JobID: "deleted", WorkpoolID: "pool-1", State: JobStatusDeleted},
	}}
	w.A.SetJobSummaryStore(store)
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "deleted", WorkpoolID: "pool-1", Status: TaskStatusPending})

	require.NoError(t, w.A.runJobSummaryPoll(context.Background()))
	require.NoError(t, w.A.updateJobSummary(context.Background(), store.byID["deleted"]))

	assert.Equal(t, JobStatusDeleted, store.byID["deleted"].State)
	assert.Zero(t, store.saves)
}

// A job whose submission has written only some of its tasks must not look
// finished once the written ones are done: the missing ones count as pending.
func TestJobSummaryPoll_UnwrittenTasksKeepJobPending(t *testing.T) {
	w := newWorld()
	store := &recordingJobSummaries{byID: map[string]*JobSummary{
		"job-1": {JobID: "job-1", WorkpoolID: "pool-1", State: JobStatusPending, TaskCount: 5},
	}}
	w.A.SetJobSummaryStore(store)
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "job-1", WorkpoolID: "pool-1", Status: "success"})
	w.Tasks.Add(&Task{TaskID: "t2", JobID: "job-1", WorkpoolID: "pool-1", Status: "success"})

	require.NoError(t, w.A.runJobSummaryPoll(context.Background()))

	s := store.byID["job-1"]
	assert.Equal(t, JobStatusPending, s.State)
	assert.ElementsMatch(t, []StateCount{{State: "success", Count: 2}, {State: "pending", Count: 3}}, s.Tasks)
}

// Once a partly written job is killed its missing tasks will never run, so
// they count as killed and the job can finish.
func TestJobSummaryPoll_UnwrittenTasksOfKilledJobCountAsKilled(t *testing.T) {
	w := newWorld()
	store := &recordingJobSummaries{byID: map[string]*JobSummary{
		"job-1": {JobID: "job-1", WorkpoolID: "pool-1", State: JobStatusPending, TaskCount: 5},
	}}
	w.A.SetJobSummaryStore(store)
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "job-1", WorkpoolID: "pool-1", Status: "success"})
	w.Tasks.Add(&Task{TaskID: "t2", JobID: "job-1", WorkpoolID: "pool-1", Status: "killed"})

	require.NoError(t, w.A.runJobSummaryPoll(context.Background()))

	s := store.byID["job-1"]
	assert.Equal(t, JobStatusKilled, s.State)
	assert.ElementsMatch(t, []StateCount{{State: "success", Count: 1}, {State: "killed", Count: 4}}, s.Tasks)
}

// Summaries written before task_count existed have TaskCount 0 and are
// computed from the tasks alone.
func TestWithUnwrittenTasks_ZeroTaskCountIsIgnored(t *testing.T) {
	assert.Equal(t, map[string]int{"success": 2}, withUnwrittenTasks(map[string]int{"success": 2}, 0))
}

// fakeJobResultWriter records job_summary.json writes, failing the first
// failFirst attempts. onWrite, if set, runs at the start of each attempt.
type fakeJobResultWriter struct {
	failFirst int
	attempts  int
	written   []string
	onWrite   func()
}

func (f *fakeJobResultWriter) WriteJobSummary(_ context.Context, jobID string) error {
	f.attempts++
	if f.onWrite != nil {
		f.onWrite()
	}
	if f.attempts <= f.failFirst {
		return errors.New("gcs unavailable")
	}
	f.written = append(f.written, jobID)
	return nil
}

func finishedJobWorld(writer *fakeJobResultWriter) (*World, *recordingJobSummaries) {
	w := newWorld()
	store := &recordingJobSummaries{byID: map[string]*JobSummary{
		"job-1": {JobID: "job-1", WorkpoolID: "pool-1", State: JobStatusInProgress},
	}}
	w.A.SetJobSummaryStore(store)
	w.A.SetJobResultWriter(writer)
	w.Tasks.Add(&Task{TaskID: "t1", JobID: "job-1", WorkpoolID: "pool-1", Status: "success"})
	return w, store
}

// The file is written before the job is recorded as finished.
func TestJobSummaryPoll_WritesFileBeforeMarkingTerminal(t *testing.T) {
	writer := &fakeJobResultWriter{}
	w, store := finishedJobWorld(writer)
	writer.onWrite = func() {
		assert.Equal(t, JobStatusInProgress, store.byID["job-1"].State, "state must not be terminal yet")
	}

	require.NoError(t, w.A.runJobSummaryPoll(context.Background()))

	assert.Equal(t, []string{"job-1"}, writer.written)
	assert.Equal(t, JobStatusSuccess, store.byID["job-1"].State)
}

// If the write fails the job isn't marked finished and nothing else is
// updated, so the next poll retries it; the failure shows in the monitor log.
func TestJobSummaryPoll_FailedWriteLeavesJobNonTerminalAndRetries(t *testing.T) {
	writer := &fakeJobResultWriter{failFirst: 2}
	w, store := finishedJobWorld(writer)

	for i := 0; i < 2; i++ {
		require.NoError(t, w.A.runJobSummaryPoll(context.Background()))
		assert.Equal(t, JobStatusInProgress, store.byID["job-1"].State, "attempt %d", i+1)
		assert.Zero(t, store.saves, "attempt %d must not save", i+1)
	}
	var logged int
	for _, e := range w.A.ErrorLog().Entries() {
		if strings.Contains(e.Message, "job_summary.json") && strings.Contains(e.Message, "job-1") {
			logged++
		}
	}
	assert.Equal(t, 2, logged)

	// Third attempt succeeds and the job finishes.
	require.NoError(t, w.A.runJobSummaryPoll(context.Background()))
	assert.Equal(t, JobStatusSuccess, store.byID["job-1"].State)
	assert.Equal(t, []string{"job-1"}, writer.written)
	assert.Equal(t, 3, writer.attempts)
}

// Non-terminal jobs never write the file.
func TestJobSummaryPoll_NonTerminalJobDoesNotWriteFile(t *testing.T) {
	writer := &fakeJobResultWriter{}
	w, store := finishedJobWorld(writer)
	w.Tasks.Add(&Task{TaskID: "t2", JobID: "job-1", WorkpoolID: "pool-1", Status: TaskStatusRunning})

	require.NoError(t, w.A.runJobSummaryPoll(context.Background()))

	assert.Equal(t, JobStatusInProgress, store.byID["job-1"].State)
	assert.Zero(t, writer.attempts)
}
