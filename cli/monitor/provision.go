package monitor

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"time"
)

const batchIDChars = "abcdefghijklmnopqrstuvwxyz0123456789"

// CreateBatchID generates a random batch ID for a new GCP Batch job submission.
func CreateBatchID() string {
	const idLen = 30
	b := make([]byte, idLen)
	for i := range b {
		b[i] = batchIDChars[rand.IntN(len(batchIDChars))]
	}
	return "sprinkles-" + string(b)
}

// runProvisioningPoll is the provisioning loop. Runs every 1 minute.
// For each workpool it compares pending task demand against active worker supply
// and submits BatchAPIRequests to close the gap, preferring preemptible VMs up to the
// workpool's budget before falling back to non-preemptible.
func (a *Monitor) runProvisioningPoll(ctx context.Context) error {

	all, err := a.listActivePools(ctx)
	if err != nil {
		return fmt.Errorf("list workpools: %w", err)
	}
	a.vlogf("list work pools returned %d", len(all))
	var pools []*WorkPoolWithState
	for _, ws := range all {
		a.vlogf("runProvisioningPoll pool %s status = %s", ws.Pool.WorkpoolID, string(ws.State.State))
		if ws.State.State != WorkPoolStatusHalted {
			pools = append(pools, ws)
		}
	}
	a.vlogf("After filtering out halted: %d", len(pools))

	if len(pools) > 0 {
		a.lastActivity = time.Now()
		a.vlogf("provisioning poll: Found %d active workpools", len(pools))

		for _, ws := range pools {
			if err := a.runProvisioningPollForWorkpool(ctx, ws); err != nil {
				log.Printf("provisioning poll: workpool %s: %v", ws.Pool.WorkpoolID, err)
				a.errorLog.Add("provisioning poll: workpool %s: %v", ws.Pool.WorkpoolID, err)
			}
			// Last step for each pool: halt it if its most recent batch
			// outcomes (including failed create-job attempts) all failed.
			if err := a.checkHaltThreshold(ctx, ws.Pool, ws.State); err != nil {
				log.Printf("provisioning poll: workpool %s: %v", ws.Pool.WorkpoolID, err)
				a.errorLog.Add("provisioning poll: workpool %s: %v", ws.Pool.WorkpoolID, err)
			}
		}
	}
	return nil
}

func (a *Monitor) runProvisioningPollForWorkpool(ctx context.Context, ws *WorkPoolWithState) error {
	// workpool.status is the provisioning guard: halted means stop.
	if ws.State.State == WorkPoolStatusHalted {
		return nil
	}

	pool := ws.Pool
	now := a.clock.Now()

	taskCounts, err := a.tasks.CountByWorkpool(ctx, pool.WorkpoolID)
	if err != nil {
		return fmt.Errorf("count tasks: %w", err)
	}
	// Demand is every task that needs a worker: pending tasks waiting for one,
	// plus claimed/running/writing tasks that are occupying one.
	pendingCount := taskCounts[string(TaskStatusPending)]
	demand := pendingCount +
		taskCounts[string(TaskStatusClaimed)] +
		taskCounts[string(TaskStatusRunning)] +
		taskCounts[string(TaskStatusWriting)]

	// Count VMs already requested (pending or started) rather than live workers.
	// Workers take time to start, so counting heartbeats would trigger double-provisioning
	// while the first batch is still coming up. Workers known to have exited
	// (ExitedVMCount) are subtracted: a batch stays "started" until its last VM
	// finishes, and without this a lingering worker would make the whole batch
	// look like it still supplies its original VM count, blocking new requests.
	activeBatches, err := a.batches.ListByWorkpool(ctx, pool.WorkpoolID, []BatchStatus{
		BatchStatusPending, BatchStatusStarted,
	})
	if err != nil {
		return fmt.Errorf("list active batches: %w", err)
	}
	requestedCount := 0
	for _, b := range activeBatches {
		requestedCount += max(0, b.ExpectedVMCount-b.ExitedVMCount)
	}

	target := min(pool.MaxWorkerCount, demand)
	needed := max(0, target-requestedCount)
	if needed == 0 {
		a.vlogf("provisioning poll: %d pending tasks (%d total demand) in pool %s, but %d already requested, so nothing more needed", pendingCount, demand, pool.WorkpoolID, requestedCount)
		return nil
	}

	maxPerRequest := param(pool.MaxWorkersPerRequest, defaultMaxWorkersPerRequest)
	toRequest := min(needed, maxPerRequest)

	// MaxPreemptibleWorkerAttempts is enforced as a rolling budget, not a
	// lifetime total: it's the number of zombie incidents (our proxy for
	// preemption — see IncidentTypeZombie) tolerated within
	// defaultPreemptionLookbackWindow before falling back to on-demand.
	// This lets each new job get its own full preemptible allowance rather
	// than being starved by an earlier job's usage of the same workpool.
	since := now.Add(-defaultPreemptionLookbackWindow)
	recentZombies, err := a.events.ListRecentWorkpoolIncidentsByType(ctx, pool.WorkpoolID, IncidentTypeZombie, since)
	if err != nil {
		return fmt.Errorf("list recent zombie incidents for workpool %s: %w", pool.WorkpoolID, err)
	}

	provisionMode := pool.ProvisionMode
	if provisionMode == "" {
		provisionMode = "spot"
	}

	switch provisionMode {
	case "normal":
		a.vlogf("monitor: submitting a batch request for %d normal VMs (already requested %d)", toRequest, requestedCount)
		if err := a.submitBatch(ctx, pool, toRequest, "normal", now); err != nil {
			return fmt.Errorf("submit normal batch: %w", err)
		}
	case "flex":
		a.vlogf("monitor: submitting a batch request for %d flex VMs (already requested %d)", toRequest, requestedCount)
		if err := a.submitBatch(ctx, pool, toRequest, "flex", now); err != nil {
			return fmt.Errorf("submit flex batch: %w", err)
		}
	default: // "spot"
		remainingSpot := max(0, pool.MaxPreemptibleWorkerAttempts-len(recentZombies))
		spotCount := min(toRequest, remainingSpot)
		normalCount := toRequest - spotCount

		a.vlogf("monitor: submitting a batch request for %d spot VMs and %d normal VMs (already requested %d)", spotCount, normalCount, requestedCount)
		if spotCount > 0 {
			if err := a.submitBatch(ctx, pool, spotCount, "spot", now); err != nil {
				return fmt.Errorf("submit spot batch: %w", err)
			}
		}

		if normalCount > 0 {
			if err := a.submitBatch(ctx, pool, normalCount, "normal", now); err != nil {
				return fmt.Errorf("submit normal batch: %w", err)
			}
		}
	}

	return nil
}

// submitBatch creates a BatchAPIRequest in Firestore and the corresponding GCP Batch API job.
func (a *Monitor) submitBatch(ctx context.Context, pool *WorkPool, vmCount int, provisionMode string, now time.Time) error {
	batchID := CreateBatchID()

	jobID, err := a.batchAPI.CreateJob(ctx, &WorkerJobSpec{
		WorkpoolID:            pool.WorkpoolID,
		BatchID:               batchID,
		ProjectID:             pool.ProjectID,
		Region:                pool.Region,
		MachineType:           pool.MachineType,
		VMCount:               vmCount,
		ProvisionMode:         provisionMode,
		Accelerators:          pool.Accelerators,
		RootDir:               pool.RootDir,
		SprinklesWorkerGCSPath: pool.SprinklesWorkerGCSPath,
		EmptyVolumes:          pool.EmptyVolumes,
		GCSMounts:             pool.GCSMounts,
		Resources:             pool.Resources,
		ServiceAccount:        pool.ServiceAccount,
		Labels:                pool.Labels,
		DBName:                a.dbName,
		LingerTime:            pool.LingerTime,
		BootDiskSizeGb:        pool.BootDiskSizeGb,
		BootDiskType:          pool.BootDiskType})
	if err != nil {
		a.recordIncident(ctx, pool.WorkpoolID, IncidentTypeBatchCreateFailure, err.Error())
		if a.batchOutcomes != nil {
			if pubErr := a.batchOutcomes.PublishBatchFailed(ctx, pool.WorkpoolID, err.Error()); pubErr != nil {
				log.Printf("submitBatch: publish batch_failed for workpool %s: %v", pool.WorkpoolID, pubErr)
			}
		}
		return fmt.Errorf("create GCP batch job: %w", err)
	}

	batch := &BatchAPIRequest{
		BatchID:         batchID,
		JobID:           jobID,
		ProjectID:       pool.ProjectID,
		WorkpoolID:      pool.WorkpoolID,
		ExpectedVMCount: vmCount,
		Preemptible:     provisionMode == "spot",
		SubmittedAt:     now,
		Expiry:          now.Add(7 * 24 * time.Hour),
		Status:          BatchStatusPending,
		Labels:          pool.Labels,
	}
	if err := a.batches.Create(ctx, batch); err != nil {
		return fmt.Errorf("save batch record: %w", err)
	}
	a.stats.Add(PollerProvisioning, "batches_submitted", 1)
	a.stats.Add(PollerProvisioning, "vms_requested", int64(vmCount))
	return nil
}
