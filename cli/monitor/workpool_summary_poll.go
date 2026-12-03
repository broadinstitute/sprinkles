package monitor

import (
	"context"
	"fmt"
	"log"
	"time"
)

// runWorkPoolSummaryPoll recomputes WorkPoolSummary for every workpool and
// writes both the current document and a history snapshot to Firestore.
// It also queries the Events collection for new job_created events since the
// last poll and transitions any idle workpool with a new job to ok.
func (a *Monitor) runWorkPoolSummaryPoll(ctx context.Context) error {
	// Collect workpool IDs that have received a new job since the last poll.
	poolsWithNewJob := make(map[string]bool)
	if a.events != nil {
		events, err := a.events.ListJobCreatedSince(ctx, a.lastEventTime)
		if err != nil {
			log.Printf("workpool summary poll: list job_created events: %v", err)
		} else {
			for _, e := range events {
				poolsWithNewJob[e.WorkpoolID] = true
				if e.Timestamp.After(a.lastEventTime) {
					a.lastEventTime = e.Timestamp
				}
			}
		}
	}

	// Recompute every pool that isn't idle, plus any idle pool that just
	// received a job (which is what flips it to ok). Idle pools with no new
	// job are skipped, so the cost doesn't grow with the number of pools
	// that have ever existed.
	activePools, err := a.listActivePools(ctx)
	if err != nil {
		return err
	}
	have := make(map[string]bool, len(activePools))
	for _, ws := range activePools {
		have[ws.Pool.WorkpoolID] = true
	}
	for id := range poolsWithNewJob {
		if have[id] {
			continue
		}
		ws, err := a.pools.Get(ctx, id)
		if err != nil {
			// e.g. the workpool has expired since the event was recorded.
			log.Printf("workpool summary poll: load workpool %s for new job: %v", id, err)
			continue
		}
		activePools = append(activePools, ws)
	}

	for _, ws := range activePools {
		if err := a.updateWorkPoolSummary(ctx, ws); err != nil {
			log.Printf("workpool summary poll: pool %s: %v", ws.Pool.WorkpoolID, err)
		}
	}
	return nil
}

func (a *Monitor) vlogfIfChanged(msg, oldValue, newValue string) {
	if oldValue != newValue {
		a.vlogf("%s: %s -> %s", msg, oldValue, newValue)
	}
}

func (a *Monitor) updateWorkPoolSummary(ctx context.Context, ws *WorkPoolWithState) error {
	pool := ws.Pool
	state := ws.State
	if state.State == "" {
		state.State = WorkPoolStatusIdle
	}

	now := time.Now()

	// Collect all batches and derive counts.
	batches, err := a.batches.ListAllByWorkpool(ctx, pool.WorkpoolID)
	if err != nil {
		return err
	}

	batchStateCounts := make(map[string]int)
	preemptibleBatchIDs := make(map[string]bool)
	var expectedPreemptible, expectedNonpreemptible, unhealthyCount, activeBatchCount int
	for _, b := range batches {
		batchStateCounts[string(b.Status)]++
		if b.Unhealthy {
			unhealthyCount++
		}
		active := b.Status == BatchStatusPending || b.Status == BatchStatusStarted
		if active {
			activeBatchCount++
		}
		// A batch stays started until its last VM finishes, so subtract VMs
		// whose workers have already exited; otherwise they'd show up on the
		// dashboard as pending (expected - started) forever. Matches the
		// provisioning poll's requestedCount.
		remaining := max(0, b.ExpectedVMCount-b.ExitedVMCount)
		if b.Preemptible {
			preemptibleBatchIDs[b.BatchID] = true
			if active {
				expectedPreemptible += remaining
			}
		} else if active {
			expectedNonpreemptible += remaining
		}
	}

	// Split workers into preemptible and non-preemptible using the batch map.
	workers, err := a.workers.ListAllForWorkpool(ctx, pool.WorkpoolID)
	if err != nil {
		return err
	}
	preemptibleWorkerCounts := make(map[string]int)
	nonpreemptibleWorkerCounts := make(map[string]int)
	for _, w := range workers {
		if preemptibleBatchIDs[w.BatchID] {
			preemptibleWorkerCounts[w.Status]++
		} else {
			nonpreemptibleWorkerCounts[w.Status]++
		}
	}

	// Task counts across all statuses for this workpool.
	taskCounts, err := a.tasks.CountByWorkpool(ctx, pool.WorkpoolID)
	if err != nil {
		return err
	}

	// With no live workers, nothing can be running the pool's tasks. Kill any
	// that claim to be, and recount so this summary reflects it.
	if liveWorkerCount(workers) == 0 && activeTaskCount(taskCounts) > 0 {
		if a.killTasksWithNoLiveWorkers(ctx, pool.WorkpoolID) > 0 {
			if taskCounts, err = a.tasks.CountByWorkpool(ctx, pool.WorkpoolID); err != nil {
				return err
			}
		}
	}

	// idle only when no non-terminal workers, tasks or batches remain. A
	// batch that is still pending/started means VMs may still be running (or
	// about to) even once every task is done and the workers have stopped.
	nonTerminal := activeBatchCount
	for _, w := range workers {
		if w.Status != "stopped" && w.Status != "zombie" {
			nonTerminal++
		}
	}
	for s, n := range taskCounts {
		if s != "success" && s != "error" && s != "failed" && s != "killed" {
			nonTerminal += n
		}
	}

	log.Printf("pool %s has %d nonterminals", state.WorkpoolID, nonTerminal)

	// StateMessage/LastIncidentAt/IncidentCount, and the ok/unhealthy
	// decision below, are both derived from the same workpool_incident
	// events recorded in the last hour, rather than carried as persisted
	// mutable state — see recordIncident.
	var stateMessage string
	var lastIncidentAt time.Time
	incidentCount := 0
	if a.events != nil {
		incidents, err := a.events.ListRecentWorkpoolIncidents(ctx, pool.WorkpoolID, a.clock.Now().Add(-defaultHaltCheckWindow))
		if err != nil {
			return fmt.Errorf("list recent workpool incidents for workpool %s: %w", pool.WorkpoolID, err)
		}
		incidentCount = len(incidents)
		if incidentCount > 0 {
			// ListRecentWorkpoolIncidents returns most-recent-first.
			stateMessage = incidents[0].Message
			lastIncidentAt = incidents[0].Timestamp
		}
	}

	oldState := state.State
	var newState WorkPoolStatus
	switch {
	case nonTerminal == 0:
		newState = WorkPoolStatusIdle
	case oldState == WorkPoolStatusHalted:
		// Halted is sticky; only draining to zero nonTerminal work (above)
		// clears it. checkHaltThreshold owns entering this state.
		newState = WorkPoolStatusHalted
	case incidentCount > 0:
		newState = WorkPoolStatusUnhealthy
	default:
		newState = WorkPoolStatusOK
	}

	if newState != oldState {
		a.vlogfIfChanged("Updating state", string(oldState), string(newState))
		state.State = newState
		message := ""
		if newState == WorkPoolStatusUnhealthy {
			message = stateMessage
		}
		if err := a.saveState(ctx, state, message); err != nil {
			return err
		}
		a.stats.Add(PollerWorkPoolSummary, "state_transitions", 1)
		// The set of idle pools just changed, so what the other pollers last
		// learned about it is stale.
		a.activePoolCount.Store(activePoolCountUnknown)
	}

	batchCounts := taskCountsFromMap(batchStateCounts)
	preemptibleWorkers := taskCountsFromMap(preemptibleWorkerCounts)
	nonpreemptibleWorkers := taskCountsFromMap(nonpreemptibleWorkerCounts)
	tasks := taskCountsFromMap(taskCounts)

	summary := &WorkPoolSummary{
		WorkpoolID:                    pool.WorkpoolID,
		MachineType:                   pool.MachineType,
		MaxPreemptibleWorkerAttempts:  pool.MaxPreemptibleWorkerAttempts,
		Expiry:                        now.Add(7 * 24 * time.Hour),
		LastUpdated:                   now,
		State:                         state.State,
		StateMessage:                  stateMessage,
		LastIncidentAt:                lastIncidentAt,
		IncidentCount:                 incidentCount,
		ExpectedPreemptibleWorkers:    expectedPreemptible,
		ExpectedNonpreemptibleWorkers: expectedNonpreemptible,
		UnhealthyBatchCount:           unhealthyCount,
		BatchAPIRequestCounts:         batchCounts,
		PreemptibleWorkers:            preemptibleWorkers,
		NonpreemptibleWorkers:         nonpreemptibleWorkers,
		Tasks:                         tasks,
	}
	if err := a.workPoolSummaries.Save(ctx, summary); err != nil {
		return err
	}

	history := &WorkPoolSummaryHistory{
		WorkpoolID:                    pool.WorkpoolID,
		Timestamp:                     now,
		Expiry:                        now.Add(7 * 24 * time.Hour),
		State:                         state.State,
		StateMessage:                  stateMessage,
		LastIncidentAt:                lastIncidentAt,
		IncidentCount:                 incidentCount,
		ExpectedPreemptibleWorkers:    expectedPreemptible,
		ExpectedNonpreemptibleWorkers: expectedNonpreemptible,
		UnhealthyBatchCount:           unhealthyCount,
		BatchAPIRequestCounts:         batchCounts,
		PreemptibleWorkers:            preemptibleWorkers,
		NonpreemptibleWorkers:         nonpreemptibleWorkers,
		Tasks:                         tasks,
	}
	if err := a.workPoolSummaries.SaveHistory(ctx, history); err != nil {
		return err
	}
	a.stats.Add(PollerWorkPoolSummary, "pools_recomputed", 1)
	return nil
}

// liveWorkerCount counts workers with status "started" — registered and not
// known to have stopped or died. A worker whose heartbeat has expired but
// that task recovery hasn't marked zombie yet still counts.
func liveWorkerCount(workers []*Worker) int {
	n := 0
	for _, w := range workers {
		if w.Status == "started" {
			n++
		}
	}
	return n
}

// activeTaskCount sums the claimed/running/writing entries of a task status
// count map.
func activeTaskCount(counts map[string]int) int {
	n := 0
	for _, s := range activeTasks {
		n += counts[string(s)]
	}
	return n
}

// noLiveWorkersKillReason is recorded as the failure_reason of tasks killed by
// killTasksWithNoLiveWorkers.
const noLiveWorkersKillReason = "Workpool has no live workers, so this task was not actually running"

// killTasksWithNoLiveWorkers is called when a workpool has no live workers
// but some tasks are claimed/running/writing. No worker can be running them,
// so this is an inconsistency (e.g. a lost update) that nothing else would
// ever resolve: mark those tasks killed. Each kill re-checks, in a
// transaction, that the task is still active, so one that finished or was
// reset since it was listed is left alone. Returns how many tasks were
// killed. Errors go to the monitor log; they don't fail the summary.
//
// This also runs when a pool is starting up from zero workers, so it guards
// against a new worker that registered and claimed a task after the caller
// listed workers: the workers are listed again *after* the active tasks, and
// if any is live the pass is skipped (the next poll re-evaluates). A worker
// registers before it claims, so any claim the task list could include is
// visible to that second listing. What remains is a task that was active
// with a dead owner when listed, then reset and re-claimed by a new worker
// before its kill — vanishingly unlikely, and deliberately not handled.
func (a *Monitor) killTasksWithNoLiveWorkers(ctx context.Context, workpoolID string) int {
	tasks, err := a.tasks.ListActiveByWorkpool(ctx, workpoolID)
	if err != nil {
		a.errorLog.Add("workpool summary poll: pool %s has no live workers: list active tasks: %v", workpoolID, err)
		return 0
	}
	if len(tasks) == 0 {
		return 0
	}
	workers, err := a.workers.ListAllForWorkpool(ctx, workpoolID)
	if err != nil {
		a.errorLog.Add("workpool summary poll: pool %s has no live workers: re-list workers: %v", workpoolID, err)
		return 0
	}
	if liveWorkerCount(workers) > 0 {
		log.Printf("workpool summary poll: pool %s gained a live worker while checking for orphaned tasks; skipping", workpoolID)
		return 0
	}

	killedCount := 0
	jobIDs := make(map[string]bool)
	for _, t := range tasks {
		killed, err := a.tasks.KillIfActive(ctx, t.TaskID, noLiveWorkersKillReason)
		if err != nil {
			a.errorLog.Add("workpool summary poll: pool %s has no live workers: kill task %s: %v", workpoolID, t.TaskID, err)
			continue
		}
		if !killed {
			continue
		}
		// Not expected: task recovery and the workers' own final writes
		// should have left no active tasks behind. Worth investigating.
		a.errorLog.Add("workpool summary poll: WARNING: workpool %s has no live workers but task %s (job %s) was %s (owner %q); marked it killed",
			workpoolID, t.TaskID, t.JobID, t.Status, t.OwningWorkerID)
		a.stats.Add(PollerWorkPoolSummary, "orphaned_tasks_killed", 1)
		killedCount++
		jobIDs[t.JobID] = true
	}

	// A job whose summary already went terminal (e.g. "success" with a task
	// still running) is never recomputed by the job summary poll; recompute
	// it now so it reflects the kill. Non-terminal jobs are left to that poll.
	if a.jobSummaries != nil {
		for jobID := range jobIDs {
			if err := a.reviveJobSummary(ctx, jobID); err != nil {
				a.errorLog.Add("workpool summary poll: pool %s has no live workers: recompute job summary %s: %v", workpoolID, jobID, err)
			}
		}
	}
	return killedCount
}

// RunWorkPoolSummaryPoll runs one workpool-summary pass. Exported for functional tests.
func (a *Monitor) RunWorkPoolSummaryPoll(ctx context.Context) error {
	return a.runWorkPoolSummaryPoll(ctx)
}
