package monitor

import (
	"context"
	"fmt"
	"log"
)

// runRequeueOrphanedTasks is the task recovery poller. Runs every 30s with no GCP API calls.
// For every worker whose heartbeat has expired, it orphans any active tasks back to pending
// so they can be picked up by a healthy worker.
func (a *Monitor) runRequeueOrphanedTasks(ctx context.Context) error {
	now := a.clock.Now()

	expired, err := a.workers.ListExpired(ctx, now)
	if err != nil {
		return fmt.Errorf("list expired workers: %w", err)
	}

	for _, w := range expired {
		// A heartbeat expiring without a clean shutdown means the worker
		// crashed, was preempted, or otherwise stopped responding — distinct
		// from "stopped" (a clean shutdown), and worth recording as an
		// incident.
		//
		// MarkZombie is conditional: if the worker heartbeated (or shut down)
		// since ListExpired, it isn't marked and its tasks must be left
		// alone. Marking first, and only then resetting tasks, means a
		// worker whose tasks get reset can never heartbeat again — its next
		// heartbeat sees "zombie" and the worker exits.
		marked, err := a.workers.MarkZombie(ctx, w.WorkerID, now)
		if err != nil {
			// Still "started", so the next pass retries it.
			log.Printf("task recovery: mark worker %s zombie: %v", w.WorkerID, err)
			continue
		}
		if !marked {
			log.Printf("task recovery: worker %s is no longer expired; leaving its tasks alone", w.WorkerID)
			continue
		}
		a.stats.Add(PollerTaskRecovery, "workers_marked_zombie", 1)
		if a.workerEvents != nil {
			if err := a.workerEvents.PublishWorkerStopped(ctx, w.WorkerID, w.WorkpoolID, false); err != nil {
				log.Printf("task recovery: publish worker_stopped for zombie worker %s: %v", w.WorkerID, err)
			}
		}
		a.recordIncident(ctx, w.WorkpoolID, IncidentTypeZombie, fmt.Sprintf("Worker %s stopped responding (heartbeat expired)", w.WorkerID))

		tasks, err := a.tasks.ListByWorker(ctx, w.WorkerID, activeTasks)
		if err != nil {
			// Log and continue so one bad worker doesn't block the rest.
			log.Printf("task recovery: list tasks for worker %s: %v", w.WorkerID, err)
			continue
		}

		for _, t := range tasks {
			reset, err := a.tasks.ResetToPending(ctx, t.TaskID, t.JobID, w.WorkerID, t.Status)
			if err != nil {
				log.Printf("task recovery: reset task %s to pending: %v", t.TaskID, err)
			} else if !reset {
				log.Printf("task recovery: task %s changed since it was listed (was %s, owned by %s); not resetting", t.TaskID, t.Status, w.WorkerID)
			} else {
				a.stats.Add(PollerTaskRecovery, "tasks_requeued", 1)
			}
		}
	}
	return nil
}
