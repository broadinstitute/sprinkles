package functest_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	monitor "github.com/broadinstitute/sprinkles/monitor"
	"github.com/broadinstitute/sprinkles/scheduler"
)

// TestAdapterRoundTrips exercises each Firestore adapter store's read/write/query
// methods against the real emulator to confirm field names, queries, and ordering
// are correct.
func TestAdapterRoundTrips(t *testing.T) {
	startFirestoreEmulator(t)
	ctx := context.Background()
	fs := newFirestoreClient(t, ctx)

	t.Run("WorkPoolStore", func(t *testing.T) {
		pools := monitor.NewFirestoreWorkPoolStore(fs)
		poolID := "pool-" + randomID()

		writeWorkPool(t, ctx, fs, &fsWorkPoolDoc{
			WorkpoolID: poolID,
			Region:     "us-central1",
		})

		ws, err := pools.Get(ctx, poolID)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if ws.Pool.WorkpoolID != poolID {
			t.Errorf("WorkpoolID: want %s, got %s", poolID, ws.Pool.WorkpoolID)
		}
		if ws.Pool.Region != "us-central1" {
			t.Errorf("Region: want us-central1, got %s", ws.Pool.Region)
		}

		all, err := pools.ListAll(ctx)
		if err != nil {
			t.Fatalf("ListAll: %v", err)
		}
		found := false
		for _, p := range all {
			if p.Pool.WorkpoolID == poolID {
				found = true
			}
		}
		if !found {
			t.Errorf("ListAll: pool %s not found", poolID)
		}

		if err := pools.SaveState(ctx, &monitor.WorkPoolState{
			WorkpoolID: poolID,
			State:      monitor.WorkPoolStatusOK,
		}); err != nil {
			t.Fatalf("SaveState: %v", err)
		}
		updated, err := pools.Get(ctx, poolID)
		if err != nil {
			t.Fatalf("Get after SaveState: %v", err)
		}
		if updated.State.State != monitor.WorkPoolStatusOK {
			t.Errorf("State after SaveState: want ok, got %s", updated.State.State)
		}
	})

	t.Run("BatchRequestStore", func(t *testing.T) {
		batches := monitor.NewFirestoreBatchRequestStore(fs)
		batchID := "batch-" + randomID()
		jobID := "gcpjob-" + randomID()
		poolID := "pool-" + randomID()
		now := time.Now().UTC().Truncate(time.Millisecond)

		batch := &monitor.BatchAPIRequest{
			BatchID:         batchID,
			JobID:           jobID,
			WorkpoolID:      poolID,
			ExpectedVMCount: 2,
			Preemptible:     true,
			SubmittedAt:     now,
			Status:          monitor.BatchStatusPending,
		}
		if err := batches.Create(ctx, batch); err != nil {
			t.Fatalf("Create: %v", err)
		}

		got, err := batches.Get(ctx, batchID)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.ExpectedVMCount != 2 {
			t.Errorf("ExpectedVMCount: want 2, got %d", got.ExpectedVMCount)
		}
		if !got.Preemptible {
			t.Error("Preemptible: want true")
		}

		byJob, err := batches.GetByJobID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetByJobID: %v", err)
		}
		if byJob == nil || byJob.BatchID != batchID {
			t.Errorf("GetByJobID: want batch %s, got %v", batchID, byJob)
		}

		// Second batch in the same pool — failed, non-preemptible.
		batch2 := &monitor.BatchAPIRequest{
			BatchID:         "batch-" + randomID(),
			WorkpoolID:      poolID,
			ExpectedVMCount: 3,
			Preemptible:     false,
			SubmittedAt:     now.Add(time.Second),
			Status:          monitor.BatchStatusFailed,
		}
		if err := batches.Create(ctx, batch2); err != nil {
			t.Fatalf("Create batch2: %v", err)
		}

		list, err := batches.ListByWorkpool(ctx, poolID, []monitor.BatchStatus{
			monitor.BatchStatusPending, monitor.BatchStatusFailed,
		})
		if err != nil {
			t.Fatalf("ListByWorkpool: %v", err)
		}
		if len(list) != 2 {
			t.Errorf("ListByWorkpool: want 2, got %d", len(list))
		}
		// DESC by submitted_at: batch2 first.
		if list[0].BatchID != batch2.BatchID {
			t.Errorf("ListByWorkpool order: want %s first, got %s", batch2.BatchID, list[0].BatchID)
		}

		// Save: update status.
		got.Status = monitor.BatchStatusStarted
		if err := batches.Save(ctx, got); err != nil {
			t.Fatalf("Save: %v", err)
		}
		reread, _ := batches.Get(ctx, batchID)
		if reread.Status != monitor.BatchStatusStarted {
			t.Errorf("Status after Save: want started, got %s", reread.Status)
		}
	})

	t.Run("EventStore", func(t *testing.T) {
		events := monitor.NewFirestoreEventStore(fs)
		poolID := "pool-" + randomID()
		now := time.Now().UTC()
		since := now.Add(-time.Hour)

		writeWorkpoolIncident(t, ctx, fs, &fsWorkpoolIncidentDoc{
			Timestamp:    now,
			WorkpoolID:   poolID,
			StateMessage: "worker w1 stopped responding",
			IncidentType: monitor.IncidentTypeZombie,
		})
		writeWorkpoolIncident(t, ctx, fs, &fsWorkpoolIncidentDoc{
			Timestamp:    now,
			WorkpoolID:   poolID,
			StateMessage: "too many VMs running",
			IncidentType: monitor.IncidentTypeOverProvisioned,
		})

		all, err := events.ListRecentWorkpoolIncidents(ctx, poolID, since)
		if err != nil {
			t.Fatalf("ListRecentWorkpoolIncidents: %v", err)
		}
		if len(all) != 2 {
			t.Errorf("ListRecentWorkpoolIncidents: want 2, got %d", len(all))
		}

		// This query needs a composite Firestore index on
		// (workpool_id ==, type ==, incident_type ==, timestamp >, ORDER BY
		// timestamp) — this test exists to catch a missing index.
		zombies, err := events.ListRecentWorkpoolIncidentsByType(ctx, poolID, monitor.IncidentTypeZombie, since)
		if err != nil {
			t.Fatalf("ListRecentWorkpoolIncidentsByType: %v", err)
		}
		if len(zombies) != 1 {
			t.Errorf("ListRecentWorkpoolIncidentsByType: want 1, got %d", len(zombies))
		}
		if len(zombies) > 0 && zombies[0].IncidentType != monitor.IncidentTypeZombie {
			t.Errorf("ListRecentWorkpoolIncidentsByType: want incident_type %s, got %s", monitor.IncidentTypeZombie, zombies[0].IncidentType)
		}
	})

	t.Run("WorkerStore", func(t *testing.T) {
		workers := monitor.NewFirestoreWorkerStore(fs)
		now := time.Now().UTC()
		batchID := "batch-" + randomID()
		poolID := "pool-" + randomID()

		expiredWorker := &fsWorkerDoc{
			WorkerID:        "worker-" + randomID(),
			WorkpoolID:      poolID,
			BatchID:         batchID,
			InstanceName:    "vm-expired",
			Status:          "started",
			HeartbeatExpiry: now.Add(-5 * time.Minute),
		}
		aliveWorker := &fsWorkerDoc{
			WorkerID:        "worker-" + randomID(),
			WorkpoolID:      poolID,
			BatchID:         batchID,
			InstanceName:    "vm-alive",
			HeartbeatExpiry: now.Add(5 * time.Minute),
		}
		writeWorker(t, ctx, fs, expiredWorker)
		writeWorker(t, ctx, fs, aliveWorker)

		expired, err := workers.ListExpired(ctx, now)
		if err != nil {
			t.Fatalf("ListExpired: %v", err)
		}
		foundExpired := false
		for _, w := range expired {
			if w.WorkerID == expiredWorker.WorkerID {
				foundExpired = true
			}
			if w.WorkerID == aliveWorker.WorkerID {
				t.Errorf("ListExpired: alive worker %s should not appear", aliveWorker.WorkerID)
			}
		}
		if !foundExpired {
			t.Errorf("ListExpired: expired worker not returned")
		}

		byBatch, err := workers.ListByBatch(ctx, batchID)
		if err != nil {
			t.Fatalf("ListByBatch: %v", err)
		}
		if len(byBatch) < 2 {
			t.Errorf("ListByBatch: want >= 2, got %d", len(byBatch))
		}

		count, err := workers.CountActive(ctx, poolID, now)
		if err != nil {
			t.Fatalf("CountActive: %v", err)
		}
		if count != 1 {
			t.Errorf("CountActive: want 1, got %d", count)
		}

		// MarkZombie only marks a worker that is still started and expired.
		aliveWorker.Status = "started"
		writeWorker(t, ctx, fs, aliveWorker)
		if marked, err := workers.MarkZombie(ctx, aliveWorker.WorkerID, now); err != nil || marked {
			t.Errorf("MarkZombie(alive worker): want (false, nil), got (%v, %v)", marked, err)
		}
		if marked, err := workers.MarkZombie(ctx, expiredWorker.WorkerID, now); err != nil || !marked {
			t.Errorf("MarkZombie(expired worker): want (true, nil), got (%v, %v)", marked, err)
		}
		// Already zombie: not marked again.
		if marked, err := workers.MarkZombie(ctx, expiredWorker.WorkerID, now); err != nil || marked {
			t.Errorf("MarkZombie(zombie worker): want (false, nil), got (%v, %v)", marked, err)
		}
		statusOf := func(id string) string {
			snap, err := fs.Collection(monitor.CollectionWorkers).Doc(id).Get(ctx)
			if err != nil {
				t.Fatalf("reading worker %s: %v", id, err)
			}
			var d fsWorkerDoc
			snap.DataTo(&d)
			return d.Status
		}
		if got := statusOf(expiredWorker.WorkerID); got != "zombie" {
			t.Errorf("expired worker status: want zombie, got %s", got)
		}
		if got := statusOf(aliveWorker.WorkerID); got != "started" {
			t.Errorf("alive worker status: want started, got %s", got)
		}
	})

	t.Run("TaskStore_KillIfActive", func(t *testing.T) {
		tasks := monitor.NewFirestoreTaskStore(fs, nil)
		poolID := "pool-" + randomID()
		live := &fsWorkerDoc{WorkerID: "worker-" + randomID(), WorkpoolID: poolID, Status: "started"}
		dead := &fsWorkerDoc{WorkerID: "worker-" + randomID(), WorkpoolID: poolID, Status: "zombie"}
		writeWorker(t, ctx, fs, live)
		writeWorker(t, ctx, fs, dead)

		newTask := func(status, owner string) string {
			doc := &fsTaskDoc{TaskID: "task-" + randomID(), JobID: "job-1", WorkpoolID: poolID, Status: status, OwningWorkerID: owner}
			writeTask(t, ctx, fs, doc)
			return doc.TaskID
		}
		ownedByLive := newTask("running", live.WorkerID)
		ownedByDead := newTask("writing", dead.WorkerID)
		ownedByMissing := newTask("claimed", "worker-never-registered")
		unowned := newTask("running", "")
		pending := newTask("pending", "")

		seeded := map[string]time.Time{}
		for _, id := range []string{ownedByLive, ownedByDead, ownedByMissing, unowned, pending} {
			snap, err := fs.Collection(monitor.CollectionTasks).Doc(id).Get(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var d fsTaskDoc
			snap.DataTo(&d)
			if d.LastUpdated.IsZero() {
				t.Fatalf("seeded task %s has no last_updated", id)
			}
			seeded[id] = d.LastUpdated
		}

		active, err := tasks.ListActiveByWorkpool(ctx, poolID)
		if err != nil {
			t.Fatalf("ListActiveByWorkpool: %v", err)
		}
		if len(active) != 4 {
			t.Errorf("ListActiveByWorkpool: want 4, got %d", len(active))
		}

		for _, tc := range []struct {
			name, id, wantStatus string
			wantKilled           bool
		}{
			{"owner live", ownedByLive, "killed", true},
			{"owner zombie", ownedByDead, "killed", true},
			{"owner missing", ownedByMissing, "killed", true},
			{"no owner", unowned, "killed", true},
			{"not active", pending, "pending", false},
		} {
			killed, err := tasks.KillIfActive(ctx, tc.id, "test reason")
			if err != nil {
				t.Fatalf("%s: KillIfActive: %v", tc.name, err)
			}
			if killed != tc.wantKilled {
				t.Errorf("%s: killed: want %v, got %v", tc.name, tc.wantKilled, killed)
			}
			snap, err := fs.Collection(monitor.CollectionTasks).Doc(tc.id).Get(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var after struct {
				Status         string    `firestore:"status"`
				OwningWorkerID string    `firestore:"owning_worker_id"`
				FailureReason  string    `firestore:"failure_reason"`
				LastUpdated    time.Time `firestore:"last_updated"`
			}
			snap.DataTo(&after)
			if tc.wantKilled && !after.LastUpdated.After(seeded[tc.id]) {
				t.Errorf("%s: last_updated %v not advanced past %v (server timestamp invariant)", tc.name, after.LastUpdated, seeded[tc.id])
			}
			if after.Status != tc.wantStatus {
				t.Errorf("%s: status: want %s, got %s", tc.name, tc.wantStatus, after.Status)
			}
			if tc.wantKilled && (after.OwningWorkerID != "" || after.FailureReason != "test reason") {
				t.Errorf("%s: want owner cleared and failure_reason set, got owner=%q reason=%q", tc.name, after.OwningWorkerID, after.FailureReason)
			}
		}
	})

	t.Run("TaskStore", func(t *testing.T) {
		tasks := monitor.NewFirestoreTaskStore(fs, nil)
		workerID := "worker-" + randomID()
		jobID := "job-" + randomID()
		poolID := "pool-" + randomID()

		claimedTask := &fsTaskDoc{
			TaskID:         "task-" + randomID(),
			JobID:          jobID,
			WorkpoolID:     poolID,
			Status:         "claimed",
			OwningWorkerID: workerID,
		}
		runningTask := &fsTaskDoc{
			TaskID:         "task-" + randomID(),
			JobID:          jobID,
			WorkpoolID:     poolID,
			Status:         "running",
			OwningWorkerID: workerID,
		}
		pendingTask := &fsTaskDoc{
			TaskID:     "task-" + randomID(),
			JobID:      jobID,
			WorkpoolID: poolID,
			Status:     "pending",
		}
		writeTask(t, ctx, fs, claimedTask)
		writeTask(t, ctx, fs, runningTask)
		writeTask(t, ctx, fs, pendingTask)

		byWorker, err := tasks.ListByWorker(ctx, workerID,
			[]monitor.TaskStatus{monitor.TaskStatusClaimed, monitor.TaskStatusRunning})
		if err != nil {
			t.Fatalf("ListByWorker: %v", err)
		}
		if len(byWorker) != 2 {
			t.Errorf("ListByWorker: want 2, got %d", len(byWorker))
		}

		count, err := tasks.CountPending(ctx, poolID)
		if err != nil {
			t.Fatalf("CountPending: %v", err)
		}
		if count != 1 {
			t.Errorf("CountPending: want 1, got %d", count)
		}

		var claimedBefore fsTaskDoc
		if snap, err := fs.Collection(monitor.CollectionTasks).Doc(claimedTask.TaskID).Get(ctx); err != nil {
			t.Fatal(err)
		} else {
			snap.DataTo(&claimedBefore)
		}
		claimedSeeded := claimedBefore.LastUpdated

		// Stale expectations (wrong status, or wrong owner) leave the task alone.
		if reset, err := tasks.ResetToPending(ctx, claimedTask.TaskID, jobID, workerID, monitor.TaskStatusRunning); err != nil || reset {
			t.Errorf("ResetToPending(wrong status): want (false, nil), got (%v, %v)", reset, err)
		}
		if reset, err := tasks.ResetToPending(ctx, claimedTask.TaskID, jobID, "other-worker", monitor.TaskStatusClaimed); err != nil || reset {
			t.Errorf("ResetToPending(wrong owner): want (false, nil), got (%v, %v)", reset, err)
		}
		if reset, err := tasks.ResetToPending(ctx, claimedTask.TaskID, jobID, workerID, monitor.TaskStatusClaimed); err != nil || !reset {
			t.Fatalf("ResetToPending: want (true, nil), got (%v, %v)", reset, err)
		}
		snap, err := fs.Collection(monitor.CollectionTasks).Doc(claimedTask.TaskID).Get(ctx)
		if err != nil {
			t.Fatalf("reading task after reset: %v", err)
		}
		var after fsTaskDoc
		snap.DataTo(&after)
		if !after.LastUpdated.After(claimedSeeded) {
			t.Errorf("last_updated after ResetToPending: %v not advanced past %v", after.LastUpdated, claimedSeeded)
		}
		if after.Status != "pending" {
			t.Errorf("status after ResetToPending: want pending, got %s", after.Status)
		}
		if after.OwningWorkerID != "" {
			t.Errorf("owning_worker_id after ResetToPending: want empty, got %s", after.OwningWorkerID)
		}

		counts, err := tasks.CountByJob(ctx, jobID)
		if err != nil {
			t.Fatalf("CountByJob: %v", err)
		}
		// claimed was reset to pending above, so: pending=2, running=1
		if counts["pending"] != 2 {
			t.Errorf("CountByJob pending: want 2, got %d", counts["pending"])
		}
		if counts["running"] != 1 {
			t.Errorf("CountByJob running: want 1, got %d", counts["running"])
		}
	})

	t.Run("TaskStore_CountsByStatus", func(t *testing.T) {
		tasks := monitor.NewFirestoreTaskStore(fs, nil)
		poolID, otherPool := "pool-"+randomID(), "pool-"+randomID()
		jobID := "job-" + randomID()
		want := map[string]int{"pending": 3, "claimed": 1, "running": 2, "writing": 1, "success": 4, "error": 1, "failed": 2, "killed": 1}
		for status, n := range want {
			for i := 0; i < n; i++ {
				writeTask(t, ctx, fs, &fsTaskDoc{TaskID: "task-" + randomID(), JobID: jobID, WorkpoolID: poolID, Status: status})
			}
		}
		// Neighbours that must not be counted.
		writeTask(t, ctx, fs, &fsTaskDoc{TaskID: "task-" + randomID(), JobID: "other-job", WorkpoolID: otherPool, Status: "pending"})

		byWorkpool, err := tasks.CountByWorkpool(ctx, poolID)
		if err != nil {
			t.Fatalf("CountByWorkpool: %v", err)
		}
		byJob, err := tasks.CountByJob(ctx, jobID)
		if err != nil {
			t.Fatalf("CountByJob: %v", err)
		}
		for name, got := range map[string]map[string]int{"CountByWorkpool": byWorkpool, "CountByJob": byJob} {
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: want %v, got %v", name, want, got)
			}
		}
		if empty, err := tasks.CountByWorkpool(ctx, "no-such-pool"); err != nil || len(empty) != 0 {
			t.Errorf("CountByWorkpool(empty pool): want (empty, nil), got (%v, %v)", empty, err)
		}
	})

	t.Run("JobSummaryStore", func(t *testing.T) {
		summaries := monitor.NewFirestoreJobSummaryStore(fs)
		jobID := "job-" + randomID()

		summary := &monitor.JobSummary{
			JobID:      jobID,
			WorkpoolID: "pool-test",
			State:      monitor.JobStatusPending,
			Expiry:     time.Now().Add(24 * time.Hour),
		}
		if err := summaries.Create(ctx, summary); err != nil {
			t.Fatalf("Create: %v", err)
		}

		list, err := summaries.ListNonTerminal(ctx)
		if err != nil {
			t.Fatalf("ListNonTerminal: %v", err)
		}
		found := false
		for _, s := range list {
			if s.JobID == jobID {
				found = true
			}
		}
		if !found {
			t.Errorf("ListNonTerminal: job %s not found", jobID)
		}

		summary.State = monitor.JobStatusSuccess
		if err := summaries.Save(ctx, summary); err != nil {
			t.Fatalf("Save: %v", err)
		}
		// After becoming terminal, ListNonTerminal should no longer include it.
		list2, err := summaries.ListNonTerminal(ctx)
		if err != nil {
			t.Fatalf("ListNonTerminal after terminal: %v", err)
		}
		for _, s := range list2 {
			if s.JobID == jobID {
				t.Errorf("ListNonTerminal: terminal job %s should not appear", jobID)
			}
		}

		history := &monitor.JobSummaryHistory{
			JobID:      jobID,
			WorkpoolID: "pool-test",
			Timestamp:  time.Now(),
			State:      monitor.JobStatusSuccess,
		}
		if err := summaries.SaveHistory(ctx, history); err != nil {
			t.Fatalf("SaveHistory: %v", err)
		}
	})
}

// TestOrphanRequeue verifies that RunRequeueOrphanedTasks resets tasks owned by
// an expired worker back to pending while leaving tasks owned by an alive worker
// unchanged.
func TestOrphanRequeue(t *testing.T) {
	startFirestoreEmulator(t)
	ctx := context.Background()
	fs := newFirestoreClient(t, ctx)

	now := time.Now().UTC()
	clock := scheduler.NewFakeClock(now)

	expiredWorkerID := "worker-expired-" + randomID()
	aliveWorkerID := "worker-alive-" + randomID()
	poolID := "pool-" + randomID()

	writeWorker(t, ctx, fs, &fsWorkerDoc{
		WorkerID:        expiredWorkerID,
		WorkpoolID:      poolID,
		Status:          "started",
		HeartbeatExpiry: now.Add(-10 * time.Minute),
	})
	writeWorker(t, ctx, fs, &fsWorkerDoc{
		WorkerID:        aliveWorkerID,
		WorkpoolID:      poolID,
		HeartbeatExpiry: now.Add(10 * time.Minute),
	})

	claimedTask := &fsTaskDoc{
		TaskID:         "task-" + randomID(),
		WorkpoolID:     poolID,
		Status:         "claimed",
		OwningWorkerID: expiredWorkerID,
	}
	runningTask := &fsTaskDoc{
		TaskID:         "task-" + randomID(),
		WorkpoolID:     poolID,
		Status:         "running",
		OwningWorkerID: expiredWorkerID,
	}
	aliveTask := &fsTaskDoc{
		TaskID:         "task-" + randomID(),
		WorkpoolID:     poolID,
		Status:         "claimed",
		OwningWorkerID: aliveWorkerID,
	}
	writeTask(t, ctx, fs, claimedTask)
	writeTask(t, ctx, fs, runningTask)
	writeTask(t, ctx, fs, aliveTask)

	workers := monitor.NewFirestoreWorkerStore(fs)
	tasks := monitor.NewFirestoreTaskStore(fs, nil)
	m, _ := newMonitorWithStores(
		clock,
		monitor.NewFirestoreWorkPoolStore(fs),
		monitor.NewFirestoreBatchRequestStore(fs),
		workers,
		tasks,
	)

	if err := m.RunRequeueOrphanedTasks(ctx); err != nil {
		t.Fatalf("RunRequeueOrphanedTasks: %v", err)
	}

	checkStatus := func(taskID, wantStatus string) {
		t.Helper()
		snap, err := fs.Collection(monitor.CollectionTasks).Doc(taskID).Get(ctx)
		if err != nil {
			t.Fatalf("reading task %s: %v", taskID, err)
		}
		var doc fsTaskDoc
		snap.DataTo(&doc)
		if doc.Status != wantStatus {
			t.Errorf("task %s: want status=%s, got %s", taskID, wantStatus, doc.Status)
		}
		if wantStatus == "pending" && doc.OwningWorkerID != "" {
			t.Errorf("task %s: want owning_worker_id cleared, got %s", taskID, doc.OwningWorkerID)
		}
	}

	checkStatus(claimedTask.TaskID, "pending")
	checkStatus(runningTask.TaskID, "pending")
	checkStatus(aliveTask.TaskID, "claimed") // alive worker's task must not be touched
}

// TestReviveJobSummary verifies that a terminal JobSummary whose tasks have
// been put back to pending (a job retry) is recomputed to pending with its
// expiry extended, and that a summary that is still correctly terminal stays so.
func TestReviveJobSummary(t *testing.T) {
	startFirestoreEmulator(t)
	ctx := context.Background()
	fs := newFirestoreClient(t, ctx)
	clock := scheduler.NewFakeClock(time.Now().UTC())
	poolID := "pool-" + randomID()

	summaries := monitor.NewFirestoreJobSummaryStore(fs)
	tasks := monitor.NewFirestoreTaskStore(fs, nil)
	m, _ := newMonitorWithStores(
		clock,
		monitor.NewFirestoreWorkPoolStore(fs),
		monitor.NewFirestoreBatchRequestStore(fs),
		monitor.NewFirestoreWorkerStore(fs),
		tasks,
	)
	m.SetJobSummaryStore(summaries)

	seed := func(taskStatus string) string {
		jobID := "job-" + randomID()
		writeTask(t, ctx, fs, &fsTaskDoc{
			TaskID: "task-" + randomID(), JobID: jobID, WorkpoolID: poolID, Status: taskStatus,
		})
		if err := summaries.Create(ctx, &monitor.JobSummary{
			JobID: jobID, WorkpoolID: poolID, State: monitor.JobStatusError,
			Expiry: time.Now().Add(time.Hour),
		}); err != nil {
			t.Fatalf("Create JobSummary: %v", err)
		}
		return jobID
	}
	state := func(jobID string) monitor.JobSummary {
		got, err := summaries.Get(ctx, jobID)
		if err != nil || got == nil {
			t.Fatalf("Get JobSummary %s: %v (%v)", jobID, got, err)
		}
		return *got
	}

	retried := seed("pending")
	if err := m.ReviveJobSummary(ctx, retried); err != nil {
		t.Fatalf("ReviveJobSummary: %v", err)
	}
	got := state(retried)
	if got.State != monitor.JobStatusPending {
		t.Errorf("retried job: want state pending, got %s", got.State)
	}
	if !got.Expiry.After(time.Now().Add(24 * time.Hour)) {
		t.Errorf("retried job: expiry not extended: %v", got.Expiry)
	}

	// Tasks still errored: recomputing leaves it terminal.
	unchanged := seed("error")
	if err := m.ReviveJobSummary(ctx, unchanged); err != nil {
		t.Fatalf("ReviveJobSummary: %v", err)
	}
	if got := state(unchanged); got.State != monitor.JobStatusError {
		t.Errorf("unchanged job: want state error, got %s", got.State)
	}

	// Deleted is final: even though the tasks are pending (e.g. a retry raced
	// the delete), the summary must stay deleted and be left untouched.
	deletedID := seed("pending")
	if _, err := fs.Collection(monitor.CollectionJobSummary).Doc(deletedID).Update(ctx, []firestore.Update{{Path: "state", Value: string(monitor.JobStatusDeleted)}}); err != nil {
		t.Fatalf("marking summary deleted: %v", err)
	}
	if err := m.ReviveJobSummary(ctx, deletedID); err != nil {
		t.Fatalf("ReviveJobSummary on deleted job: %v", err)
	}
	if got := state(deletedID); got.State != monitor.JobStatusDeleted {
		t.Errorf("deleted job: want state to stay deleted, got %s", got.State)
	}

	// A job with no summary is a no-op.
	if err := m.ReviveJobSummary(ctx, "no-such-job"); err != nil {
		t.Errorf("missing summary: want no error, got %v", err)
	}
}

// TestJobSummaryPollPublishesTerminationEvent verifies that RunJobSummaryPoll
// updates a JobSummary to the correct terminal status and publishes a
// job_terminated event exactly once.
func TestJobSummaryPollPublishesTerminationEvent(t *testing.T) {
	startFirestoreEmulator(t)
	ctx := context.Background()
	fs := newFirestoreClient(t, ctx)

	clock := scheduler.NewFakeClock(time.Now().UTC())

	jobID := "job-" + randomID()
	poolID := "pool-" + randomID()

	// Write 3 tasks all in success state.
	for i := range 3 {
		writeTask(t, ctx, fs, &fsTaskDoc{
			TaskID:     fmt.Sprintf("task-%s-%d", randomID(), i),
			JobID:      jobID,
			WorkpoolID: poolID,
			Status:     "success",
		})
	}

	// Create a JobSummary in pending state.
	summaries := monitor.NewFirestoreJobSummaryStore(fs)
	if err := summaries.Create(ctx, &monitor.JobSummary{
		JobID:      jobID,
		WorkpoolID: poolID,
		State:      monitor.JobStatusPending,
		Expiry:     time.Now().Add(24 * time.Hour),
	}); err != nil {
		t.Fatalf("Create JobSummary: %v", err)
	}

	tasks := monitor.NewFirestoreTaskStore(fs, nil)
	m, pub := newMonitorWithStores(
		clock,
		monitor.NewFirestoreWorkPoolStore(fs),
		monitor.NewFirestoreBatchRequestStore(fs),
		monitor.NewFirestoreWorkerStore(fs),
		tasks,
	)
	m.SetJobSummaryStore(summaries)

	if err := m.RunJobSummaryPoll(ctx); err != nil {
		t.Fatalf("RunJobSummaryPoll: %v", err)
	}

	// Verify the JobSummary was updated to success.
	snap, err := fs.Collection(monitor.CollectionJobSummary).Doc(jobID).Get(ctx)
	if err != nil {
		t.Fatalf("reading JobSummary: %v", err)
	}
	var got monitor.JobSummary
	if err := snap.DataTo(&got); err != nil {
		t.Fatalf("decoding JobSummary: %v", err)
	}
	if got.State != monitor.JobStatusSuccess {
		t.Errorf("JobSummary.State: want %s, got %s", monitor.JobStatusSuccess, got.State)
	}

	// Verify exactly one job_terminated event was published for this job.
	events := pub.Events()
	if len(events) != 1 {
		t.Errorf("job_terminated events: want 1, got %d", len(events))
	} else if events[0] != jobID {
		t.Errorf("job_terminated jobID: want %s, got %s", jobID, events[0])
	}
}
