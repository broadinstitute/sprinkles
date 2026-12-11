package dev

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/pubsub/v2"
	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/storage"
	"github.com/broadinstitute/sprinkles"
	"github.com/broadinstitute/sprinkles/dev/webui"
	"github.com/broadinstitute/sprinkles/gcsurl"
	"github.com/broadinstitute/sprinkles/monitor"
	"github.com/google/uuid"
	"github.com/urfave/cli"
	iamcredentials "google.golang.org/api/iamcredentials/v1"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// ----- handler context -----

type dashboardServer struct {
	project string
	fs      *firestore.Client
	ps      *pubsub.Client
	// gcs is created on first use (see gcsClient) to delete job_summary.json
	// when a job is retried; its credentials need delete access on
	// config.GCSPrefix.
	gcsOnce sync.Once
	gcs     *storage.Client
	gcsErr  error
	// batchAPI is created on first use (see batchAPIClient) to terminate a
	// workpool's Batch jobs; tests may set it directly.
	batchOnce sync.Once
	batchAPI  monitor.BatchAPIClient
	batchErr  error
	config    *SprinklesConfig
	errorLog  *monitor.ErrorLog
	// pollerStats is nil when no monitor runs in this process.
	pollerStats *monitor.PollerStats
}

// sprinklesConfigCollection is the Firestore collection holding SprinklesConfig
// documents, and sprinklesConfigDocID is the ID of the single doc read at
// dashboard-backend startup.
const (
	sprinklesConfigCollection = "SprinklesConfig"
	sprinklesConfigDocID      = "default"
)

// SprinklesConfig holds settings needed to service requests that aren't yet
// part of the public API surface (openapi.yaml) and so can't be supplied by a
// caller. It is read from the Firestore doc
// SprinklesConfig/default at dashboard-backend startup.
type SprinklesConfig struct {
	// GCSPrefix is the GCS prefix under which task result and log paths are
	// written, e.g. "gs://my-bucket/results".
	GCSPrefix string `firestore:"gcs_prefix" json:"gcsPrefix"`
	// SubscriberSA is the service account email used to generate short-lived
	// Pub/Sub tokens for the subscription endpoint. If empty, that endpoint
	// returns an error.
	SubscriberSA string `firestore:"subscriber_sa" json:"subscriberSA"`
	// SprinklesWorkerGCSPath is the default GCS path to the sprinkles-worker
	// binary/image, used when a submitted workpool omits sprinklesWorkerGCSPath.
	SprinklesWorkerGCSPath string `firestore:"sprinkles_worker_gcs_path" json:"sprinklesWorkerGCSPath"`
	// ServiceAccount is the default GCP service account email worker VMs run
	// as, used when a submitted workpool omits serviceAccount.
	ServiceAccount string `firestore:"service_account" json:"serviceAccount"`
	// Region is the default GCP region worker VMs are provisioned in, used
	// when a submitted workpool omits region.
	Region string `firestore:"region" json:"region"`
	// Zones is the default set of GCP zones eligible for worker VM placement,
	// used when a submitted workpool omits zones.
	Zones []string `firestore:"zones" json:"zones"`
}

// loadSprinklesConfig reads the SprinklesConfig/default doc from Firestore. It
// returns an error (wrapping codes.NotFound semantics) if the doc doesn't exist,
// since dashboard-backend has no built-in defaults to fall back to.
func loadSprinklesConfig(ctx context.Context, fs *firestore.Client) (*SprinklesConfig, error) {
	snap, err := fs.Collection(sprinklesConfigCollection).Doc(sprinklesConfigDocID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			return nil, fmt.Errorf("%s/%s not found in Firestore; it must be created before starting dashboard-backend", sprinklesConfigCollection, sprinklesConfigDocID)
		}
		return nil, fmt.Errorf("reading %s/%s: %w", sprinklesConfigCollection, sprinklesConfigDocID, err)
	}
	var config SprinklesConfig
	if err := snap.DataTo(&config); err != nil {
		return nil, fmt.Errorf("parsing %s/%s: %w", sprinklesConfigCollection, sprinklesConfigDocID, err)
	}
	return &config, nil
}

// ----- helpers -----

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("dashboard: writeJSON: %v", err)
	}
}

// writeError writes a body matching openapi.yaml's Error schema: {"code": ..., "error": ...}.
func writeError(w http.ResponseWriter, httpStatus int, code, msg string) {
	writeJSON(w, httpStatus, map[string]string{"error": msg, "code": code})
}

// handleAPINotFound answers unmatched /api/... paths with a JSON 404
// (matching openapi.yaml's Error schema) instead of letting them fall
// through to the "/" catch-all registered for the embedded dashboard UI and
// get served index.html with a 200.
func handleAPINotFound(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotFound, "NOT_FOUND", "no such API endpoint")
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func parseRFC3339(s string) (time.Time, error) {
	return time.Parse(time.RFC3339, s)
}

func newSubID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return "sprinkles-dash-" + hex.EncodeToString(b)
}

// ----- GET /api/v1/workpools -----

type workpoolSummaryResponse struct {
	WorkpoolID     string          `json:"workpool_id"`
	MachineType    string          `json:"machine_type"`
	Region         string          `json:"region"`
	State          string          `json:"state"`
	StateMessage   string          `json:"state_message"`
	LastIncidentAt *string         `json:"last_incident_at"`
	IncidentCount  int             `json:"incident_count"`
	Labels         []labelResponse `json:"labels"`
	Expiry         time.Time       `json:"expiry"`
}

func (s *dashboardServer) handleListWorkpools(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Load all WorkPoolSummary docs (mutable state) keyed by workpool_id.
	summaries := map[string]monitor.WorkPoolSummary{}
	summaryIter := s.fs.Collection(monitor.CollectionWorkPoolSummary).Documents(ctx)
	defer summaryIter.Stop()
	for {
		snap, err := summaryIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: ListWorkpools summary iter: %v", err)
			break
		}
		var ws monitor.WorkPoolSummary
		if err := snap.DataTo(&ws); err == nil {
			summaries[ws.WorkpoolID] = ws
		}
	}

	iter := s.fs.Collection(sprinkles.WorkpoolCollection).Documents(ctx)
	defer iter.Stop()
	result := []workpoolSummaryResponse{}
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: ListWorkpools iter: %v", err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to iterate workpools")
			return
		}
		var wp sprinkles.WorkPool
		if err := snap.DataTo(&wp); err != nil {
			log.Printf("dashboard: ListWorkpools DataTo: %v", err)
			continue
		}
		wpLabels := make([]labelResponse, len(wp.Labels))
		for i, l := range wp.Labels {
			wpLabels[i] = labelResponse{Name: l.Name, Value: l.Value}
		}
		ws := summaries[wp.WorkpoolID]
		resp := workpoolSummaryResponse{
			WorkpoolID:    wp.WorkpoolID,
			MachineType:   wp.MachineType,
			Region:        wp.Region,
			State:         string(ws.State),
			StateMessage:  ws.StateMessage,
			IncidentCount: ws.IncidentCount,
			Labels:        wpLabels,
			Expiry:        wp.Expiry,
		}
		if !ws.LastIncidentAt.IsZero() {
			t := ws.LastIncidentAt.Format(time.RFC3339)
			resp.LastIncidentAt = &t
		}
		result = append(result, resp)
	}
	writeJSON(w, http.StatusOK, result)
}

// ----- GET /api/v1/workpool/{workpool_id} -----

type workpoolDetailResponse struct {
	WorkpoolID string `json:"workpool_id"`
	// ProjectID is empty when the workpool didn't override it, meaning its
	// Batch jobs/VMs run in whichever project the backend was started with.
	ProjectID string `json:"project_id"`
	// ServiceAccount is the email of the service account worker VMs run as.
	ServiceAccount               string                    `json:"service_account"`
	MachineType                  string                    `json:"machine_type"`
	Region                       string                    `json:"region"`
	Zones                        []string                  `json:"zones"`
	RootDir                      string                    `json:"root_dir"`
	SprinklesWorkerGCSPath       string                    `json:"sprinkles_worker_gcs_path"`
	Resources                    []sprinkles.ResourceEntry `json:"resources"`
	EmptyVolumes                 []sprinkles.EmptyVolume   `json:"empty_volumes"`
	GCSMounts                    []sprinkles.GCSMount      `json:"gcs_mounts"`
	Accelerators                 []sprinkles.Accelerator   `json:"accelerators"`
	ProvisionMode                string                    `json:"provision_mode"`
	Labels                       []labelResponse           `json:"labels"`
	MaxWorkerCount               int                       `json:"max_worker_count"`
	MaxPreemptibleWorkerAttempts int                       `json:"max_preemptible_worker_attempts"`
	MaxWorkersPerRequest         int                       `json:"max_workers_per_request"`
	MaxZombiesBeforeAbort        int                       `json:"max_zombies_before_abort"`
	MaxConsecutiveFailedBatches  int                       `json:"max_consecutive_failed_batches"`
	State                        string                    `json:"state"`
	StateMessage                 string                    `json:"state_message"`
	LastIncidentAt               *string                   `json:"last_incident_at"`
	IncidentCount                int                       `json:"incident_count"`
	Expiry                       time.Time                 `json:"expiry"`
}

func (s *dashboardServer) handleGetWorkpool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workpoolID := r.PathValue("workpool_id")
	snap, err := s.fs.Collection(sprinkles.WorkpoolCollection).Doc(workpoolID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "workpool not found")
			return
		}
		log.Printf("dashboard: GetWorkpool %s: %v", workpoolID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get workpool")
		return
	}
	var wp sprinkles.WorkPool
	if err := snap.DataTo(&wp); err != nil {
		log.Printf("dashboard: GetWorkpool DataTo: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to parse workpool")
		return
	}

	// Read mutable state from WorkPoolSummary.
	var ws monitor.WorkPoolSummary
	if summarySnap, err := s.fs.Collection(monitor.CollectionWorkPoolSummary).Doc(workpoolID).Get(ctx); err == nil {
		_ = summarySnap.DataTo(&ws)
	}

	detailLabels := make([]labelResponse, len(wp.Labels))
	for i, l := range wp.Labels {
		detailLabels[i] = labelResponse{Name: l.Name, Value: l.Value}
	}
	resp := workpoolDetailResponse{
		WorkpoolID:                   wp.WorkpoolID,
		ProjectID:                    wp.ProjectID,
		ServiceAccount:               wp.ServiceAccount,
		MachineType:                  wp.MachineType,
		Region:                       wp.Region,
		Zones:                        wp.Zones,
		RootDir:                      wp.RootDir,
		SprinklesWorkerGCSPath:       wp.SprinklesWorkerGCSPath,
		Resources:                    wp.Resources,
		EmptyVolumes:                 wp.EmptyVolumes,
		GCSMounts:                    wp.GCSMounts,
		Accelerators:                 wp.Accelerators,
		ProvisionMode:                wp.ProvisionMode,
		Labels:                       detailLabels,
		MaxWorkerCount:               wp.MaxWorkerCount,
		MaxPreemptibleWorkerAttempts: wp.MaxPreemptibleWorkerAttempts,
		MaxWorkersPerRequest:         wp.MaxWorkersPerRequest,
		MaxZombiesBeforeAbort:        wp.MaxZombiesBeforeAbort,
		MaxConsecutiveFailedBatches:  wp.MaxConsecutiveFailedBatches,
		State:                        string(ws.State),
		StateMessage:                 ws.StateMessage,
		IncidentCount:                ws.IncidentCount,
		Expiry:                       wp.Expiry,
	}
	if !ws.LastIncidentAt.IsZero() {
		t := ws.LastIncidentAt.Format(time.RFC3339)
		resp.LastIncidentAt = &t
	}
	writeJSON(w, http.StatusOK, resp)
}

// ----- PATCH /api/v1/workpool/{workpool_id} -----

// updateWorkpoolRequest carries a partial update to a workpool's provisioning/
// watchdog parameters. Every field is optional (pointer); an omitted field is
// left unchanged. Note that a 0 value is meaningful and different per field:
// MaxWorkerCount/MaxPreemptibleWorkerAttempts=0 is read literally by the
// monitor (pausing provisioning / disabling preemptible VMs entirely), while
// MaxWorkersPerRequest/MaxZombiesBeforeAbort/MaxConsecutiveFailedBatches=0
// falls back to the monitor's built-in default (see monitor.param).
type updateWorkpoolRequest struct {
	MaxWorkerCount               *int `json:"max_worker_count,omitempty"`
	MaxPreemptibleWorkerAttempts *int `json:"max_preemptible_worker_attempts,omitempty"`
	MaxWorkersPerRequest         *int `json:"max_workers_per_request,omitempty"`
	MaxZombiesBeforeAbort        *int `json:"max_zombies_before_abort,omitempty"`
	MaxConsecutiveFailedBatches  *int `json:"max_consecutive_failed_batches,omitempty"`
}

type updateWorkpoolResponse struct {
	WorkpoolID                   string `json:"workpool_id"`
	MaxWorkerCount               int    `json:"max_worker_count"`
	MaxPreemptibleWorkerAttempts int    `json:"max_preemptible_worker_attempts"`
	MaxWorkersPerRequest         int    `json:"max_workers_per_request"`
	MaxZombiesBeforeAbort        int    `json:"max_zombies_before_abort"`
	MaxConsecutiveFailedBatches  int    `json:"max_consecutive_failed_batches"`
}

// handleUpdateWorkpool applies a partial update to a workpool's provisioning/
// watchdog parameters. Since monitor.WorkPoolStore reads WorkPools fresh from
// Firestore on every poll (no in-memory cache), the change takes effect on
// the monitor's next poll -- no restart required.
func (s *dashboardServer) handleUpdateWorkpool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workpoolID := r.PathValue("workpool_id")

	var req updateWorkpoolRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil && err != io.EOF {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	for name, v := range map[string]*int{
		"max_worker_count":                req.MaxWorkerCount,
		"max_preemptible_worker_attempts": req.MaxPreemptibleWorkerAttempts,
		"max_workers_per_request":         req.MaxWorkersPerRequest,
		"max_zombies_before_abort":        req.MaxZombiesBeforeAbort,
		"max_consecutive_failed_batches":  req.MaxConsecutiveFailedBatches,
	} {
		if v != nil && *v < 0 {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", fmt.Sprintf("'%s' must not be negative", name))
			return
		}
	}

	workpoolDoc := s.fs.Collection(sprinkles.WorkpoolCollection).Doc(workpoolID)

	var wp sprinkles.WorkPool
	err := s.fs.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		snap, err := tx.Get(workpoolDoc)
		if err != nil {
			return err
		}
		if err := snap.DataTo(&wp); err != nil {
			return err
		}

		var updates []firestore.Update
		if req.MaxWorkerCount != nil {
			wp.MaxWorkerCount = *req.MaxWorkerCount
			updates = append(updates, firestore.Update{Path: "max_worker_count", Value: wp.MaxWorkerCount})
		}
		if req.MaxPreemptibleWorkerAttempts != nil {
			wp.MaxPreemptibleWorkerAttempts = *req.MaxPreemptibleWorkerAttempts
			updates = append(updates, firestore.Update{Path: "max_preemptible_worker_attempts", Value: wp.MaxPreemptibleWorkerAttempts})
		}
		if req.MaxWorkersPerRequest != nil {
			wp.MaxWorkersPerRequest = *req.MaxWorkersPerRequest
			updates = append(updates, firestore.Update{Path: "max_workers_per_request", Value: wp.MaxWorkersPerRequest})
		}
		if req.MaxZombiesBeforeAbort != nil {
			wp.MaxZombiesBeforeAbort = *req.MaxZombiesBeforeAbort
			updates = append(updates, firestore.Update{Path: "max_zombies_before_abort", Value: wp.MaxZombiesBeforeAbort})
		}
		if req.MaxConsecutiveFailedBatches != nil {
			wp.MaxConsecutiveFailedBatches = *req.MaxConsecutiveFailedBatches
			updates = append(updates, firestore.Update{Path: "max_consecutive_failed_batches", Value: wp.MaxConsecutiveFailedBatches})
		}
		if len(updates) == 0 {
			return nil
		}
		return tx.Update(workpoolDoc, updates)
	})
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "workpool not found")
			return
		}
		log.Printf("dashboard: UpdateWorkpool %s: %v", workpoolID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to update workpool")
		return
	}

	writeJSON(w, http.StatusOK, updateWorkpoolResponse{
		WorkpoolID:                   workpoolID,
		MaxWorkerCount:               wp.MaxWorkerCount,
		MaxPreemptibleWorkerAttempts: wp.MaxPreemptibleWorkerAttempts,
		MaxWorkersPerRequest:         wp.MaxWorkersPerRequest,
		MaxZombiesBeforeAbort:        wp.MaxZombiesBeforeAbort,
		MaxConsecutiveFailedBatches:  wp.MaxConsecutiveFailedBatches,
	})
}

// ----- POST /api/v1/workpool/{workpool_id}/reset -----

// handleResetWorkpool clears a halted workpool back to a working state so
// provisioning can resume (see monitor.ResetHaltedWorkPool). No-op if the
// workpool isn't currently halted.
func (s *dashboardServer) handleResetWorkpool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workpoolID := r.PathValue("workpool_id")

	pools := monitor.NewFirestoreWorkPoolStore(s.fs)
	previous, err := monitor.ResetHaltedWorkPool(ctx, pools, workpoolID, time.Now())
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "workpool not found")
			return
		}
		log.Printf("dashboard: ResetWorkpool %s: %v", workpoolID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to reset workpool")
		return
	}

	newState := previous
	if previous == monitor.WorkPoolStatusHalted {
		newState = monitor.WorkPoolStatusOK
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"workpool_id":    workpoolID,
		"previous_state": previous,
		"new_state":      newState,
	})
}

// ----- POST /api/v1/workpool/{workpool_id}/terminate -----

type terminateWorkpoolResponse struct {
	WorkpoolID        string   `json:"workpool_id"`
	KilledJobs        int      `json:"killed_jobs"`
	TerminatedBatches int      `json:"terminated_batches"`
	Errors            []string `json:"errors,omitempty"`
}

// handleTerminateWorkpool shuts a workpool down completely:
//
//  1. halts it, so the monitor stops provisioning replacement batches while
//     the rest of this runs (the pool returns to idle once everything has
//     drained; a manual reset also clears it);
//  2. kills every job that still has a pending or in-flight task in the pool
//     (the same mechanism as cancelling a job);
//  3. terminates every pending/started Batch job in the pool and marks its
//     batch terminated.
//
// Failures on individual jobs or batches don't stop the rest; they are
// returned in "errors" and the response is 200 so the caller can show them.
func (s *dashboardServer) handleTerminateWorkpool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workpoolID := r.PathValue("workpool_id")
	resp := terminateWorkpoolResponse{WorkpoolID: workpoolID}

	pools := monitor.NewFirestoreWorkPoolStore(s.fs)
	ws, err := pools.Get(ctx, workpoolID)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "workpool not found")
			return
		}
		log.Printf("dashboard: TerminateWorkpool get %s: %v", workpoolID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get workpool")
		return
	}
	batchAPI, err := s.batchAPIClient(ctx)
	if err != nil {
		log.Printf("dashboard: TerminateWorkpool %s: batch API client: %v", workpoolID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to create Batch API client")
		return
	}

	addErr := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		log.Printf("dashboard: TerminateWorkpool %s: %s", workpoolID, msg)
		resp.Errors = append(resp.Errors, msg)
	}

	// 1. Stop provisioning. Without this the monitor could create new batches
	// for tasks that are still pending between the steps below.
	if ws.State.State != monitor.WorkPoolStatusHalted {
		ws.State.State = monitor.WorkPoolStatusHalted
		if err := pools.SaveState(ctx, ws.State); err != nil {
			// Carrying on would leave the pool free to re-provision.
			log.Printf("dashboard: TerminateWorkpool %s: halting: %v", workpoolID, err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to halt workpool")
			return
		}
	}

	// 2. Kill every job with live tasks in this pool.
	jobIDs := map[string]bool{}
	iter := s.fs.Collection(sprinkles.TaskCollection).
		Where("workpool_id", "==", workpoolID).
		Where("status", "in", []any{sprinkles.StatusPending, sprinkles.StatusClaimed, sprinkles.StatusRunning, sprinkles.StatusWriting}).
		Select("job_id").
		Documents(ctx)
	for {
		doc, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			addErr("listing live tasks: %v", err)
			break
		}
		if id, err := doc.DataAt("job_id"); err == nil {
			if jobID, ok := id.(string); ok {
				jobIDs[jobID] = true
			}
		}
	}
	iter.Stop()
	for _, jobID := range slices.Sorted(maps.Keys(jobIDs)) {
		if _, err := sprinkles.KillJobWithClients(ctx, s.fs, s.ps, jobID); err != nil {
			addErr("killing job %s: %v", jobID, err)
			continue
		}
		resp.KilledJobs++
	}

	// 3. Terminate the pool's live Batch jobs.
	batchStore := monitor.NewFirestoreBatchRequestStore(s.fs)
	batches, err := batchStore.ListByWorkpool(ctx, workpoolID, []monitor.BatchStatus{monitor.BatchStatusPending, monitor.BatchStatusStarted})
	if err != nil {
		addErr("listing batches: %v", err)
	}
	for _, b := range batches {
		if b.JobID != "" {
			if err := batchAPI.TerminateJob(ctx, b.JobID); err != nil {
				addErr("terminating batch job %s: %v", b.JobID, err)
				continue
			}
		}
		b.Status = monitor.BatchStatusTerminated
		b.TerminationReason = "Workpool terminated by operator"
		if err := batchStore.Save(ctx, b); err != nil {
			addErr("saving batch %s: %v", b.BatchID, err)
			continue
		}
		resp.TerminatedBatches++
	}

	writeJSON(w, http.StatusOK, resp)
}

// ----- GET /api/v1/workpool/{workpool_id}/summary -----

type statusCountResponse struct {
	State string `json:"state"`
	Count int    `json:"count"`
}

type workpoolSummaryDetailResponse struct {
	WorkpoolID                    string                `json:"workpool_id"`
	LastUpdated                   time.Time             `json:"last_updated"`
	ExpectedPreemptibleWorkers    int                   `json:"expected_preemptible_workers"`
	ExpectedNonpreemptibleWorkers int                   `json:"expected_nonpreemptible_workers"`
	UnhealthyBatchCount           int                   `json:"unhealthy_batch_count"`
	BatchAPIRequestCounts         []statusCountResponse `json:"batch_api_request_counts"`
	PreemptibleWorkers            []statusCountResponse `json:"preemptible_workers"`
	NonpreemptibleWorkers         []statusCountResponse `json:"nonpreemptible_workers"`
	Tasks                         []statusCountResponse `json:"tasks"`
}

func (s *dashboardServer) handleGetWorkpoolSummary(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workpoolID := r.PathValue("workpool_id")
	snap, err := s.fs.Collection(monitor.CollectionWorkPoolSummary).Doc(workpoolID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "workpool summary not found")
			return
		}
		log.Printf("dashboard: GetWorkpoolSummary %s: %v", workpoolID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get workpool summary")
		return
	}
	var ws monitor.WorkPoolSummary
	if err := snap.DataTo(&ws); err != nil {
		log.Printf("dashboard: GetWorkpoolSummary DataTo: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to parse workpool summary")
		return
	}
	resp := workpoolSummaryDetailResponse{
		WorkpoolID:                    ws.WorkpoolID,
		LastUpdated:                   ws.LastUpdated,
		ExpectedPreemptibleWorkers:    ws.ExpectedPreemptibleWorkers,
		ExpectedNonpreemptibleWorkers: ws.ExpectedNonpreemptibleWorkers,
		UnhealthyBatchCount:           ws.UnhealthyBatchCount,
	}
	for _, sc := range ws.BatchAPIRequestCounts {
		resp.BatchAPIRequestCounts = append(resp.BatchAPIRequestCounts, statusCountResponse{State: sc.State, Count: sc.Count})
	}
	for _, sc := range ws.PreemptibleWorkers {
		resp.PreemptibleWorkers = append(resp.PreemptibleWorkers, statusCountResponse{State: sc.State, Count: sc.Count})
	}
	for _, sc := range ws.NonpreemptibleWorkers {
		resp.NonpreemptibleWorkers = append(resp.NonpreemptibleWorkers, statusCountResponse{State: sc.State, Count: sc.Count})
	}
	for _, sc := range ws.Tasks {
		resp.Tasks = append(resp.Tasks, statusCountResponse{State: sc.State, Count: sc.Count})
	}
	writeJSON(w, http.StatusOK, resp)
}

// ----- GET /api/v1/workpool/{workpool_id}/summary-history -----

type workpoolSummaryHistoryEntryResponse struct {
	WorkpoolID                    string                `json:"workpool_id"`
	Timestamp                     time.Time             `json:"timestamp"`
	ExpectedPreemptibleWorkers    int                   `json:"expected_preemptible_workers"`
	ExpectedNonpreemptibleWorkers int                   `json:"expected_nonpreemptible_workers"`
	UnhealthyBatchCount           int                   `json:"unhealthy_batch_count"`
	BatchAPIRequestCounts         []statusCountResponse `json:"batch_api_request_counts"`
	PreemptibleWorkers            []statusCountResponse `json:"preemptible_workers"`
	NonpreemptibleWorkers         []statusCountResponse `json:"nonpreemptible_workers"`
	Tasks                         []statusCountResponse `json:"tasks"`
}

func (s *dashboardServer) handleGetWorkpoolSummaryHistory(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workpoolID := r.PathValue("workpool_id")
	iter := s.fs.Collection(monitor.CollectionWorkPoolSummaryHistory).
		Where("workpool_id", "==", workpoolID).
		OrderBy("timestamp", firestore.Asc).
		Documents(ctx)
	defer iter.Stop()

	result := []workpoolSummaryHistoryEntryResponse{}
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: GetWorkpoolSummaryHistory %s: %v", workpoolID, err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get workpool summary history")
			return
		}
		var h monitor.WorkPoolSummaryHistory
		if err := snap.DataTo(&h); err != nil {
			log.Printf("dashboard: GetWorkpoolSummaryHistory DataTo: %v", err)
			continue
		}
		entry := workpoolSummaryHistoryEntryResponse{
			WorkpoolID:                    h.WorkpoolID,
			Timestamp:                     h.Timestamp,
			ExpectedPreemptibleWorkers:    h.ExpectedPreemptibleWorkers,
			ExpectedNonpreemptibleWorkers: h.ExpectedNonpreemptibleWorkers,
			UnhealthyBatchCount:           h.UnhealthyBatchCount,
		}
		for _, sc := range h.BatchAPIRequestCounts {
			entry.BatchAPIRequestCounts = append(entry.BatchAPIRequestCounts, statusCountResponse{State: sc.State, Count: sc.Count})
		}
		for _, sc := range h.PreemptibleWorkers {
			entry.PreemptibleWorkers = append(entry.PreemptibleWorkers, statusCountResponse{State: sc.State, Count: sc.Count})
		}
		for _, sc := range h.NonpreemptibleWorkers {
			entry.NonpreemptibleWorkers = append(entry.NonpreemptibleWorkers, statusCountResponse{State: sc.State, Count: sc.Count})
		}
		for _, sc := range h.Tasks {
			entry.Tasks = append(entry.Tasks, statusCountResponse{State: sc.State, Count: sc.Count})
		}
		result = append(result, entry)
	}
	writeJSON(w, http.StatusOK, result)
}

// ----- GET /api/v1/workpool/{workpool_id}/batches -----

type batchRequestResponse struct {
	BatchID string `json:"batch_id"`
	JobID   string `json:"job_id"`
	// ProjectID is the project this batch's job and VMs live in, pinned at
	// submission time. Empty means the backend's own project.
	ProjectID             string     `json:"project_id"`
	WorkpoolID            string     `json:"workpool_id"`
	ExpectedVMCount       int        `json:"expected_vm_count"`
	Preemptible           bool       `json:"preemptible"`
	SubmittedAt           time.Time  `json:"submitted_at"`
	RunningSince          *time.Time `json:"running_since"`
	RegisteredWorkerCount int        `json:"registered_worker_count"`
	Status                string     `json:"status"`
	Unhealthy             bool       `json:"unhealthy"`
	// TerminationReason is populated when status is "terminated" — it
	// explains why the monitor itself decided to kill the job (as opposed
	// to "failed", where GCP reported the failure).
	TerminationReason string          `json:"termination_reason,omitempty"`
	Labels            []labelResponse `json:"labels"`
}

func (s *dashboardServer) handleListBatches(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workpoolID := r.PathValue("workpool_id")
	store := monitor.NewFirestoreBatchRequestStore(s.fs)
	allStatuses := []monitor.BatchStatus{
		monitor.BatchStatusPending,
		monitor.BatchStatusStarted,
		monitor.BatchStatusCompleted,
		monitor.BatchStatusFailed,
		monitor.BatchStatusTerminated,
	}
	batches, err := store.ListByWorkpool(ctx, workpoolID, allStatuses)
	if err != nil {
		log.Printf("dashboard: ListBatches %s: %v", workpoolID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list batches")
		return
	}
	result := make([]batchRequestResponse, 0, len(batches))
	for _, b := range batches {
		batchLabels := make([]labelResponse, len(b.Labels))
		for i, l := range b.Labels {
			batchLabels[i] = labelResponse{Name: l.Name, Value: l.Value}
		}
		result = append(result, batchRequestResponse{
			BatchID:               b.BatchID,
			JobID:                 b.JobID,
			ProjectID:             b.ProjectID,
			WorkpoolID:            b.WorkpoolID,
			ExpectedVMCount:       b.ExpectedVMCount,
			Preemptible:           b.Preemptible,
			SubmittedAt:           b.SubmittedAt,
			RunningSince:          b.RunningSince,
			RegisteredWorkerCount: b.RegisteredWorkerCount,
			Status:                string(b.Status),
			Unhealthy:             b.Unhealthy,
			TerminationReason:     b.TerminationReason,
			Labels:                batchLabels,
		})
	}
	writeJSON(w, http.StatusOK, result)
}

// ----- GET /api/v1/workpool/{workpool_id}/workers -----

type workerResponse struct {
	WorkerID        string    `json:"worker_id"`
	WorkpoolID      string    `json:"workpool_id"`
	BatchID         string    `json:"batch_id"`
	InstanceName    string    `json:"instance_name"`
	Status          string    `json:"status"`
	Expiry          time.Time `json:"expiry"`
	HeartbeatExpiry time.Time `json:"heartbeat_expiry"`
}

func (s *dashboardServer) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workpoolID := r.PathValue("workpool_id")
	statusFilter := r.URL.Query().Get("status")
	if statusFilter == "" {
		statusFilter = "started"
	}

	q := s.fs.Collection("Workers").Where("workpool_id", "==", workpoolID)
	if statusFilter != "all" {
		q = q.Where("status", "==", statusFilter)
	}
	iter := q.Documents(ctx)
	defer iter.Stop()

	result := []workerResponse{}
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: ListWorkers %s: %v", workpoolID, err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list workers")
			return
		}
		var wr sprinkles.WorkerRecord
		if err := snap.DataTo(&wr); err != nil {
			log.Printf("dashboard: ListWorkers DataTo: %v", err)
			continue
		}
		result = append(result, workerResponse{
			WorkerID:        wr.WorkerID,
			WorkpoolID:      wr.WorkpoolID,
			BatchID:         wr.BatchID,
			InstanceName:    wr.InstanceName,
			Status:          wr.Status,
			Expiry:          wr.Expiry,
			HeartbeatExpiry: wr.HeartbeatExpiry,
		})
	}
	writeJSON(w, http.StatusOK, result)
}

// ----- GET /api/v1/worker/{worker_id} -----

func (s *dashboardServer) handleGetWorker(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	workerID := r.PathValue("worker_id")
	snap, err := s.fs.Collection("Workers").Doc(workerID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "worker not found")
			return
		}
		log.Printf("dashboard: GetWorker %s: %v", workerID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get worker")
		return
	}
	var wr sprinkles.WorkerRecord
	if err := snap.DataTo(&wr); err != nil {
		log.Printf("dashboard: GetWorker DataTo: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to parse worker")
		return
	}
	writeJSON(w, http.StatusOK, workerResponse{
		WorkerID:        wr.WorkerID,
		WorkpoolID:      wr.WorkpoolID,
		BatchID:         wr.BatchID,
		InstanceName:    wr.InstanceName,
		Status:          wr.Status,
		Expiry:          wr.Expiry,
		HeartbeatExpiry: wr.HeartbeatExpiry,
	})
}

// ----- GET /api/v1/batch/{batch_id} -----

func (s *dashboardServer) handleGetBatch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	batchID := r.PathValue("batch_id")
	store := monitor.NewFirestoreBatchRequestStore(s.fs)
	batch, err := store.Get(ctx, batchID)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "batch not found")
			return
		}
		log.Printf("dashboard: GetBatch %s: %v", batchID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get batch")
		return
	}
	batchLabels := make([]labelResponse, len(batch.Labels))
	for i, l := range batch.Labels {
		batchLabels[i] = labelResponse{Name: l.Name, Value: l.Value}
	}
	writeJSON(w, http.StatusOK, batchRequestResponse{
		BatchID:               batch.BatchID,
		JobID:                 batch.JobID,
		ProjectID:             batch.ProjectID,
		WorkpoolID:            batch.WorkpoolID,
		ExpectedVMCount:       batch.ExpectedVMCount,
		Preemptible:           batch.Preemptible,
		SubmittedAt:           batch.SubmittedAt,
		RunningSince:          batch.RunningSince,
		RegisteredWorkerCount: batch.RegisteredWorkerCount,
		Status:                string(batch.Status),
		Unhealthy:             batch.Unhealthy,
		TerminationReason:     batch.TerminationReason,
		Labels:                batchLabels,
	})
}

// ----- POST /api/v1/job -----
//
// Request/response shapes mirror components/schemas/SubmitJobBody and
// SubmitJobResponse in openapi.yaml.

// submitFileToLocalizeRequest mirrors openapi's FileToLocalize schema, which
// already matches sprinkles.FileToLocalize's json tags.
type submitFileToLocalizeRequest = sprinkles.FileToLocalize

// submitTaskRequest mirrors openapi's Task schema.
type submitTaskRequest struct {
	FilesToLocalize []submitFileToLocalizeRequest `json:"filesToLocalize"`
	// FilesToLocalizeManifest is the gs:// path of a JSON array of
	// FileToLocalize, for file lists too large to store inline on the task
	// document (Firestore caps a document at 1 MiB). The worker downloads it
	// and localizes its entries in addition to the inline filesToLocalize.
	FilesToLocalizeManifest string   `json:"filesToLocalizeManifest,omitempty"`
	Image                   string   `json:"image"`
	Command                 []string `json:"command"`
	Destination             string   `json:"destination"`
	// Env is set in this task's container. Names must be unique and match
	// [A-Za-z_][A-Za-z0-9_]*.
	Env []sprinkles.EnvVar `json:"env,omitempty"`
	// ResultIncludePatterns / ResultExcludePatterns override the job-level
	// patterns for this task (each independently). See sprinkles.ShouldUploadResult.
	ResultIncludePatterns []string `json:"resultIncludePatterns,omitempty"`
	ResultExcludePatterns []string `json:"resultExcludePatterns,omitempty"`
}

// submitJobRequest mirrors openapi's SubmitJobBody schema.
type submitJobRequest struct {
	Name            string                        `json:"name"`
	Resources       []sprinkles.ResourceEntry     `json:"resources"`
	FilesToLocalize []submitFileToLocalizeRequest `json:"filesToLocalize"`
	// FilesToLocalizeManifest is a job-level manifest (see
	// submitTaskRequest.FilesToLocalizeManifest) given to every task that
	// doesn't set its own. A task holds a single manifest path, so setting it
	// on both the job and a task is rejected.
	FilesToLocalizeManifest string              `json:"filesToLocalizeManifest,omitempty"`
	Labels                  []sprinkles.Label   `json:"labels"`
	Tasks                   []submitTaskRequest `json:"tasks"`
	Workpool                WorkpoolSpec        `json:"workpool"`
	ResultPath              string              `json:"resultPath,omitempty"`
	// ResultIncludePatterns / ResultExcludePatterns are doublestar globs, relative
	// to the task work dir, selecting which files are uploaded to the task's result
	// path once its command exits. They default to ["**/*"] and [] (upload
	// everything) and are copied onto each task, where a task's own values win.
	ResultIncludePatterns []string `json:"resultIncludePatterns,omitempty"`
	ResultExcludePatterns []string `json:"resultExcludePatterns,omitempty"`
}

// submitJobResponse mirrors openapi's SubmitJobResponse schema.
type submitJobResponse struct {
	ID string `json:"id"`
	// Retried is true when the submission matched an existing job (same
	// result path), which was retried instead of a new job being created.
	Retried bool `json:"retried,omitempty"`
	// ResetTasks is the number of tasks put back to pending by a retry.
	ResetTasks int `json:"resetTasks,omitempty"`
	// Warning carries a non-fatal problem with a retry, e.g. a halted workpool.
	Warning string `json:"warning,omitempty"`
}

// ensureSlotsResource returns resources with a "slots" entry added, defaulting
// to 1, if one isn't already present. Every job and workpool must define a
// slots requirement so worker capacity accounting always has a value to work
// with.
func ensureSlotsResource(resources []sprinkles.ResourceEntry) []sprinkles.ResourceEntry {
	for _, r := range resources {
		if r.Name == "slots" {
			return resources
		}
	}
	return append(resources, sprinkles.ResourceEntry{Name: "slots", Value: 1})
}

// applyWorkpoolDefaults fills in fields of spec that were omitted from the
// submission with defaults, either fixed values or ones supplied by config
// (for settings not yet exposed by the openapi.yaml request schema).
func applyWorkpoolDefaults(spec *WorkpoolSpec, config *SprinklesConfig, projectID string) {
	if spec.RootDir == "" {
		spec.RootDir = "/mnt/sprinkles"
	}
	if spec.SprinklesWorkerGCSPath == "" {
		spec.SprinklesWorkerGCSPath = config.SprinklesWorkerGCSPath
	}
	if spec.ProjectID == "" {
		spec.ProjectID = projectID
	}
	if spec.ServiceAccount == "" {
		if spec.ProjectID != projectID {
			spec.ServiceAccount = "sprinkles-worker@" + spec.ProjectID + ".iam.gserviceaccount.com"
		} else {
			spec.ServiceAccount = config.ServiceAccount
		}
	}
	spec.Resources = ensureSlotsResource(spec.Resources)
	if spec.EmptyVolumes == nil {
		spec.EmptyVolumes = []sprinkles.EmptyVolume{}
	}
	if spec.GCSMounts == nil {
		spec.GCSMounts = []sprinkles.GCSMount{}
	}
	if spec.Accelerators == nil {
		spec.Accelerators = []sprinkles.Accelerator{}
	}
	if spec.ProvisionMode == "" {
		spec.ProvisionMode = "spot"
	}
	if spec.Region == "" {
		spec.Region = config.Region
	}
	if len(spec.Zones) == 0 {
		spec.Zones = config.Zones
	}
	if spec.MaxWorkerCount == 0 {
		spec.MaxWorkerCount = 1
	}
	if spec.MaxPreemptibleWorkerAttempts == 0 {
		spec.MaxPreemptibleWorkerAttempts = 1
	}
	if spec.MaxWorkersPerRequest == 0 {
		spec.MaxWorkersPerRequest = 25
	}
	if spec.VMShutdownGracePeriodSec == 0 {
		spec.VMShutdownGracePeriodSec = 600
	}
	if spec.MaxZombiesBeforeAbort == 0 {
		spec.MaxZombiesBeforeAbort = 3
	}
	if spec.MaxConsecutiveFailedBatches == 0 {
		spec.MaxConsecutiveFailedBatches = 3
	}
	if spec.LingerTimeSec == 0 {
		spec.LingerTimeSec = 600
	}
	if spec.BootDiskSizeGb == 0 {
		spec.BootDiskSizeGb = 50
	}
	if spec.BootDiskType == "" {
		spec.BootDiskType = "pd-balanced"
	}
}

// workpoolIDRe matches valid workpool IDs: at most 35 characters, starting
// with a lowercase letter, followed by lowercase letters, numbers, or '-'.
var workpoolIDRe = regexp.MustCompile(`^[a-z][a-z0-9-]{0,34}$`)

// projectIDRe matches valid GCP project IDs: 6-30 characters, starting with a
// lowercase letter, containing lowercase letters, numbers, or '-', and not
// ending in '-'. Whether the backend can actually create Batch jobs in that
// project is left to IAM.
var projectIDRe = regexp.MustCompile(`^[a-z][a-z0-9-]{4,28}[a-z0-9]$`)

// validateSubmitGCSURLs checks every gs:// URL in a submission (see package
// gcsurl: keys are percent-encoded, '#' introduces a generation), returning
// "" if they are all valid or else a message for a 400. Files to localize and
// manifests are read, so may pin a generation; result paths are written, so
// may not. Catching these here fails the submission instead of each task.
var envNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// validateTaskEnv checks a task's env list, returning a 400 message or "".
func validateTaskEnv(env []sprinkles.EnvVar) string {
	seen := make(map[string]bool, len(env))
	for _, e := range env {
		if !envNameRe.MatchString(e.Name) {
			return fmt.Sprintf("env name %q must match [A-Za-z_][A-Za-z0-9_]*", e.Name)
		}
		if seen[e.Name] {
			return fmt.Sprintf("env name %q is set more than once", e.Name)
		}
		seen[e.Name] = true
		if strings.ContainsRune(e.Value, 0) {
			return fmt.Sprintf("env %q value contains a NUL byte", e.Name)
		}
	}
	return ""
}

func validateSubmitGCSURLs(req *submitJobRequest) string {
	checkRead := func(field, u string) string {
		if _, _, _, err := gcsurl.ParseObject(u); err != nil {
			return fmt.Sprintf("%s: %v", field, err)
		}
		return ""
	}
	checkFiles := func(field string, files []submitFileToLocalizeRequest) string {
		for j, f := range files {
			if msg := checkRead(fmt.Sprintf("%s[%d].source", field, j), f.Source); msg != "" {
				return msg
			}
		}
		return ""
	}
	if req.ResultPath != "" {
		if _, _, err := gcsurl.ParseNoGeneration(req.ResultPath); err != nil {
			return fmt.Sprintf("'resultPath': %v", err)
		}
	}
	if req.FilesToLocalizeManifest != "" {
		if msg := checkRead("'filesToLocalizeManifest'", req.FilesToLocalizeManifest); msg != "" {
			return msg
		}
	}
	if msg := checkFiles("filesToLocalize", req.FilesToLocalize); msg != "" {
		return msg
	}
	for i, t := range req.Tasks {
		if t.FilesToLocalizeManifest != "" {
			if msg := checkRead(fmt.Sprintf("task %d: 'filesToLocalizeManifest'", i), t.FilesToLocalizeManifest); msg != "" {
				return msg
			}
		}
		if msg := checkFiles(fmt.Sprintf("task %d: filesToLocalize", i), t.FilesToLocalize); msg != "" {
			return msg
		}
		if t.Destination != "" {
			if _, _, err := gcsurl.ParseNoGeneration(t.Destination); err != nil {
				return fmt.Sprintf("task %d: 'destination': %v", i, err)
			}
		}
	}
	return ""
}

// validateResultPatterns returns a message for the first malformed result
// pattern, or "" if all are valid. prefix scopes the message (e.g. "task 3: ").
func validateResultPatterns(prefix string, include, exclude []string) string {
	if err := sprinkles.ValidateResultPatterns(include); err != nil {
		return fmt.Sprintf("%s'resultIncludePatterns': %v", prefix, err)
	}
	if err := sprinkles.ValidateResultPatterns(exclude); err != nil {
		return fmt.Sprintf("%s'resultExcludePatterns': %v", prefix, err)
	}
	return ""
}

func (s *dashboardServer) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req submitJobRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", "'name' is required")
		return
	}
	if req.Workpool.MachineType == "" {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", "'workpool.machineType' is required")
		return
	}
	if req.Workpool.ProjectID != "" && !projectIDRe.MatchString(req.Workpool.ProjectID) {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", "'workpool.projectID' must be a valid GCP project ID: 6-30 characters, starting with a lowercase letter, containing only lowercase letters, numbers, and '-', and not ending in '-'")
		return
	}
	if len(req.Tasks) == 0 {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", "'tasks' must contain at least one task")
		return
	}
	if req.Workpool.ProvisionMode != "" && req.Workpool.ProvisionMode != "spot" && req.Workpool.ProvisionMode != "normal" && req.Workpool.ProvisionMode != "flex" {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", "'workpool.provisionMode' must be one of 'spot', 'normal', or 'flex'")
		return
	}
	if msg := validateSubmitGCSURLs(&req); msg != "" {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", msg)
		return
	}
	if msg := validateResultPatterns("", req.ResultIncludePatterns, req.ResultExcludePatterns); msg != "" {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", msg)
		return
	}
	for i, t := range req.Tasks {
		if t.Image == "" {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "each task requires 'image'")
			return
		}
		if len(t.Command) == 0 {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "each task requires 'command'")
			return
		}
		if t.FilesToLocalizeManifest != "" && req.FilesToLocalizeManifest != "" {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", fmt.Sprintf("task %d: 'filesToLocalizeManifest' cannot be set on both the job and a task", i))
			return
		}
		if msg := validateResultPatterns(fmt.Sprintf("task %d: ", i), t.ResultIncludePatterns, t.ResultExcludePatterns); msg != "" {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", msg)
			return
		}
		if msg := validateTaskEnv(t.Env); msg != "" {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", fmt.Sprintf("task %d: %s", i, msg))
			return
		}
	}

	if user := userFromContext(ctx); user != "" {
		req.Labels = append(req.Labels, sprinkles.Label{Name: "user", Value: user})
	}
	applyWorkpoolDefaults(&req.Workpool, s.config, s.project)

	workpoolID, err := resolveWorkpoolID(&req.Workpool)
	if err != nil {
		log.Printf("dashboard: SubmitJob resolveWorkpoolID: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to resolve workpool id")
		return
	}
	workpoolSpecHash, err := computeWorkpoolSpecHash(&req.Workpool)
	if err != nil {
		log.Printf("dashboard: SubmitJob computeWorkpoolSpecHash: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to hash workpool spec")
		return
	}

	if !workpoolIDRe.MatchString(workpoolID) {
		log.Printf("dashboard: SubmitJob: workpool.id %q is invalid", workpoolID)
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", "'workpool.id' must be at most 35 characters, start with a lowercase letter, and contain only lowercase letters, numbers, and '-'")
		return
	}

	// A job's identity is its result path. If a live job already has this
	// result path, this submission is a retry of it.
	jobResultPath := strings.TrimSuffix(req.ResultPath, "/")
	if jobResultPath == "" {
		// The name is a raw key segment, so it is percent-encoded onto the
		// (already encoded) prefix.
		jobResultPath = gcsurl.Join(s.config.GCSPrefix, req.Name)
	}
	existing, err := s.findLiveJobByResultPath(ctx, jobResultPath)
	if err != nil {
		log.Printf("dashboard: SubmitJob looking up job by result path %s: %v", jobResultPath, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to look up existing job")
		return
	}
	// Once writing starts, a client that disconnects or times out must not
	// cancel it half way. (A partly written job is recovered by resubmitting
	// it, but it's better not to need to.)
	writeCtx := context.WithoutCancel(ctx)

	if existing != nil {
		missing, mismatch, err := s.checkRetryCompatible(ctx, existing, req.Tasks)
		if err != nil {
			log.Printf("dashboard: SubmitJob checking existing job %s: %v", existing.JobID, err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to check existing job")
			return
		}
		if mismatch != "" {
			writeError(w, http.StatusConflict, "CONFLICT", fmt.Sprintf("job %s with result path %s already exists and %s", existing.JobID, jobResultPath, mismatch))
			return
		}
		// An earlier submission of this job failed before writing all its
		// tasks: write the rest now, then retry as usual.
		if len(missing) > 0 {
			log.Printf("dashboard: SubmitJob job %s is missing %d of %d tasks; writing them", existing.JobID, len(missing), existing.TaskCount)
			if err := s.writeTasks(writeCtx, existing, &req, missing, time.Now()); err != nil {
				log.Printf("dashboard: SubmitJob writing missing tasks of job %s: %v", existing.JobID, err)
				writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to write missing tasks of existing job")
				return
			}
			// The job may already be terminal (if it was killed while
			// incomplete); job_created makes the monitor recompute it.
			ep := sprinkles.NewEventPublisher(s.ps.Publisher("sprinkles-events"), s.fs)
			if err := ep.PublishJobCreated(ctx, sprinkles.JobCreatedEvent{JobID: existing.JobID, WorkpoolID: existing.WorkpoolID}); err != nil {
				log.Printf("dashboard: SubmitJob publishing job_created event %s: %v", existing.JobID, err)
			}
			ep.Stop()
		}
		resp, err := s.retryJob(ctx, existing)
		if err != nil {
			log.Printf("dashboard: SubmitJob retrying job %s: %v", existing.JobID, err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to retry job")
			return
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}

	now := time.Now()
	jobExpiry := now.Add(jobExpiryTTL)
	workpool := sprinkles.WorkPool{
		WorkpoolID:             workpoolID,
		ProjectID:              req.Workpool.ProjectID,
		MachineType:            req.Workpool.MachineType,
		BootDiskSizeGb:         req.Workpool.BootDiskSizeGb,
		BootDiskType:           req.Workpool.BootDiskType,
		RootDir:                req.Workpool.RootDir,
		SprinklesWorkerGCSPath: req.Workpool.SprinklesWorkerGCSPath,
		ServiceAccount:         req.Workpool.ServiceAccount,
		Resources:              req.Workpool.Resources,
		Accelerators:           req.Workpool.Accelerators,
		ProvisionMode:          req.Workpool.ProvisionMode,
		EmptyVolumes:           req.Workpool.EmptyVolumes,
		GCSMounts:              req.Workpool.GCSMounts,
		Labels:                 req.Workpool.Labels,
		WorkpoolSpecHash:       workpoolSpecHash,
		Expiry:                 jobExpiry.Add(workpoolExpiryMargin),
		Region:                 req.Workpool.Region,
		Zones:                  req.Workpool.Zones,

		MaxWorkerCount:               req.Workpool.MaxWorkerCount,
		MaxPreemptibleWorkerAttempts: req.Workpool.MaxPreemptibleWorkerAttempts,
		MaxWorkersPerRequest:         req.Workpool.MaxWorkersPerRequest,

		VMShutdownGracePeriodSec:    req.Workpool.VMShutdownGracePeriodSec,
		MaxZombiesBeforeAbort:       req.Workpool.MaxZombiesBeforeAbort,
		MaxConsecutiveFailedBatches: req.Workpool.MaxConsecutiveFailedBatches,

		LingerTimeSec: req.Workpool.LingerTimeSec,
	}
	if _, err := s.fs.Collection(sprinkles.WorkpoolCollection).Doc(workpoolID).Set(ctx, workpool); err != nil {
		log.Printf("dashboard: SubmitJob writing workpool %s: %v", workpoolID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to write workpool")
		return
	}

	jobID := uuid.New().String()
	job := sprinkles.Job{
		JobID:      jobID,
		Name:       req.Name,
		WorkpoolID: workpoolID,
		CreatedAt:  now,
		Expiry:     jobExpiry,
		TaskCount:  len(req.Tasks),
		Resources:  ensureSlotsResource(req.Resources),
		Labels:     req.Labels,
		ResultPath: jobResultPath,
	}

	// The job and its initial JobSummary are written together, before any
	// task: a worker that claims a task looks up its job, and the summary's
	// task_count keeps the monitor from treating the job as finished while its
	// tasks are still being written. Tasks can't go in the same transaction
	// because a large job exceeds Firestore's commit size limit.
	summary := &monitor.JobSummary{
		JobID:       jobID,
		WorkpoolID:  workpoolID,
		Name:        req.Name,
		CreatedAt:   now,
		Expiry:      jobExpiry,
		LastUpdated: now,
		State:       monitor.JobStatusPending,
		Tasks:       []monitor.StateCount{{State: "pending", Count: len(req.Tasks)}},
		Labels:      toMonitorLabels(req.Labels),
		TaskCount:   len(req.Tasks),
	}
	err = s.fs.RunTransaction(writeCtx, func(ctx context.Context, tx *firestore.Transaction) error {
		if err := tx.Set(s.fs.Collection(sprinkles.JobCollection).Doc(jobID), job); err != nil {
			return err
		}
		return tx.Set(s.fs.Collection(monitor.CollectionJobSummary).Doc(jobID), summary)
	})
	if err != nil {
		log.Printf("dashboard: SubmitJob writing job %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to write job")
		return
	}

	allTasks := make([]int, len(req.Tasks))
	for i := range allTasks {
		allTasks[i] = i
	}
	if err := s.writeTasks(writeCtx, &job, &req, allTasks, now); err != nil {
		log.Printf("dashboard: SubmitJob writing tasks of job %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", fmt.Sprintf("job %s was created but writing its tasks failed; submit it again to finish writing them", jobID))
		return
	}

	// Publish job_created event so the monitor can react immediately.
	// Non-fatal: the monitor's periodic poll will pick up the job if this fails.
	ep := sprinkles.NewEventPublisher(s.ps.Publisher("sprinkles-events"), s.fs)
	defer ep.Stop()
	if err := ep.PublishJobCreated(ctx, sprinkles.JobCreatedEvent{JobID: jobID, WorkpoolID: workpoolID}); err != nil {
		log.Printf("dashboard: SubmitJob publishing job_created event %s: %v", jobID, err)
	}

	writeJSON(w, http.StatusOK, submitJobResponse{ID: jobID})
}

// gcsClient returns the server's GCS client, creating it on first use so that
// the handler can be built (and everything else served) without GCS credentials.
// GCS_EMULATOR_ENDPOINT is honoured, as elsewhere.
func (s *dashboardServer) gcsClient() (*storage.Client, error) {
	s.gcsOnce.Do(func() {
		var opts []option.ClientOption
		if endpoint := os.Getenv("GCS_EMULATOR_ENDPOINT"); endpoint != "" {
			opts = append(opts, option.WithEndpoint(endpoint), option.WithoutAuthentication())
		}
		s.gcs, s.gcsErr = storage.NewClient(context.Background(), opts...)
	})
	return s.gcs, s.gcsErr
}

// batchAPIClient returns the server's Batch API client, creating it on first
// use so the handler can be built without Batch API credentials.
func (s *dashboardServer) batchAPIClient(ctx context.Context) (monitor.BatchAPIClient, error) {
	s.batchOnce.Do(func() {
		if s.batchAPI == nil {
			s.batchAPI, s.batchErr = newBatchAPIClient(context.Background(), s.project)
		}
	})
	return s.batchAPI, s.batchErr
}

// jobIsDeleted reports whether the job's summary is in the (final) deleted
// state. A job with no summary isn't deleted.
func (s *dashboardServer) jobIsDeleted(ctx context.Context, jobID string) (bool, error) {
	snap, err := s.fs.Collection("JobSummary").Doc(jobID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			return false, nil
		}
		return false, err
	}
	state, err := snap.DataAt("state")
	if err != nil {
		return false, nil
	}
	return state == string(monitor.JobStatusDeleted), nil
}

// findLiveJobByResultPath returns the most recently created, unexpired,
// undeleted job whose result path is resultPath, or nil if there is none. A
// deleted job is skipped so that resubmitting its name starts a fresh job
// rather than trying to retry one that can never come back.
func (s *dashboardServer) findLiveJobByResultPath(ctx context.Context, resultPath string) (*sprinkles.Job, error) {
	iter := s.fs.Collection(sprinkles.JobCollection).Where("result_path", "==", resultPath).Documents(ctx)
	defer iter.Stop()

	now := time.Now()
	var best *sprinkles.Job
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			return best, nil
		}
		if err != nil {
			return nil, err
		}
		var job sprinkles.Job
		if err := snap.DataTo(&job); err != nil {
			return nil, err
		}
		if !job.Expiry.After(now) {
			continue
		}
		if best != nil && !job.CreatedAt.After(best.CreatedAt) {
			continue
		}
		deleted, err := s.jobIsDeleted(ctx, job.JobID)
		if err != nil {
			return nil, err
		}
		if deleted {
			continue
		}
		j := job
		best = &j
	}
}

// checkRetryCompatible compares a resubmission against an existing job. The
// job's task count and each existing task's command must match the
// submission; otherwise mismatch describes the difference (suitable for a
// 409). missing lists the indices of tasks the job should have but doesn't,
// because the submission that created it failed before writing them all.
func (s *dashboardServer) checkRetryCompatible(ctx context.Context, job *sprinkles.Job, reqTasks []submitTaskRequest) (missing []int, mismatch string, err error) {
	if job.TaskCount != len(reqTasks) {
		return nil, fmt.Sprintf("has %d tasks but the submission has %d", job.TaskCount, len(reqTasks)), nil
	}
	existing, err := sprinkles.NewFirestoreTaskQueue(s.fs, nil).ListTasksForJob(ctx, job.JobID)
	if err != nil {
		return nil, "", err
	}
	byIndex := make(map[int]*sprinkles.Task, len(existing))
	for _, t := range existing {
		byIndex[t.TaskIndex] = t
	}
	for i, rt := range reqTasks {
		et, ok := byIndex[i]
		if !ok {
			missing = append(missing, i)
			continue
		}
		if !slices.Equal(et.Command, rt.Command) {
			return nil, fmt.Sprintf("task %d has a different command", i), nil
		}
	}
	return missing, "", nil
}

// taskIDNamespace seeds taskIDFor. Changing it would change the IDs of the
// tasks a resubmission writes into a partly written job.
var taskIDNamespace = uuid.MustParse("6f1d4d0e-3c55-4c1b-9a8e-0d6c2f7f9b21")

// taskIDFor returns the ID of task index of job jobID. It is deterministic so
// that writing a task again (a BulkWriter retry, or a resubmission finishing a
// partly written job) can't create a second copy of it.
func taskIDFor(jobID string, index int) string {
	return uuid.NewSHA1(taskIDNamespace, fmt.Appendf(nil, "%s/%d", jobID, index)).String()
}

// resolveResultPatterns returns the result upload patterns stored on a task. A
// task's own patterns win over the job-level ones, each independently (a
// non-nil empty list is an explicit override); workers only see the task, so
// the resolved values are stored on it. Include defaults to everything.
func resolveResultPatterns(req *submitJobRequest, t submitTaskRequest) (include, exclude []string) {
	include, exclude = req.ResultIncludePatterns, req.ResultExcludePatterns
	if t.ResultIncludePatterns != nil {
		include = t.ResultIncludePatterns
	}
	if t.ResultExcludePatterns != nil {
		exclude = t.ResultExcludePatterns
	}
	if len(include) == 0 {
		include = sprinkles.DefaultResultIncludePatterns
	}
	return include, exclude
}

// writeTasks creates the tasks of job with the given indices into req.Tasks.
// It uses a BulkWriter rather than one transaction, so a job's size isn't
// limited by Firestore's commit size limit; as a result a failure can leave
// some tasks written and others not. Tasks are created, never overwritten: one
// that already exists is left alone (it may already have been claimed), so
// calling this again for the same indices is safe.
func (s *dashboardServer) writeTasks(ctx context.Context, job *sprinkles.Job, req *submitJobRequest, indices []int, now time.Time) error {
	bw := s.fs.BulkWriter(ctx)
	writes := make([]*firestore.BulkWriterJob, 0, len(indices))
	for _, i := range indices {
		t := req.Tasks[i]
		resultPath := fmt.Sprintf("%s/%d", job.ResultPath, i)
		if t.Destination != "" {
			resultPath = t.Destination
		}
		// Per-task files are localized in addition to job-level files.
		filesToLocalize := append([]sprinkles.FileToLocalize{}, req.FilesToLocalize...)
		filesToLocalize = append(filesToLocalize, t.FilesToLocalize...)
		manifest := t.FilesToLocalizeManifest
		if manifest == "" {
			manifest = req.FilesToLocalizeManifest
		}
		include, exclude := resolveResultPatterns(req, t)
		task := sprinkles.Task{
			JobID:                   job.JobID,
			TaskID:                  taskIDFor(job.JobID, i),
			TaskIndex:               i,
			WorkpoolID:              job.WorkpoolID,
			Status:                  sprinkles.StatusPending,
			Command:                 t.Command,
			DockerImage:             t.Image,
			FilesToLocalize:         filesToLocalize,
			FilesToLocalizeManifest: manifest,
			ResultIncludePatterns:   include,
			ResultExcludePatterns:   exclude,
			Env:                     t.Env,
			Labels:                  job.Labels,
			ResultPath:              resultPath,
			LogPath:                 resultPath + "/stdout.txt",
			Expiry:                  now.Add(7 * 24 * time.Hour),
		}
		j, err := bw.Create(s.fs.Collection(sprinkles.TaskCollection).Doc(task.TaskID), task)
		if err != nil {
			bw.End()
			return fmt.Errorf("queueing task %d: %w", i, err)
		}
		writes = append(writes, j)
	}
	bw.End()
	for n, j := range writes {
		if _, err := j.Results(); err != nil && grpcstatus.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("writing task %d: %w", indices[n], err)
		}
	}
	return nil
}

// jobExpiryTTL is how long a job's Firestore documents (job, summary, tasks)
// live from submission, and again from each retry.
const jobExpiryTTL = 7 * 24 * time.Hour

// workpoolExpiryMargin is how much longer than a job its workpool lives. The
// workers need the workpool for as long as the job has tasks to run, and the
// monitor reads it when the job finishes (job_summary.json includes the
// workpool config), so the workpool must never expire first.
const workpoolExpiryMargin = 24 * time.Hour

// extendWorkpoolExpiry makes the workpool outlive a job that now expires at
// jobExpiry: it sets the workpool's expiry to jobExpiry + workpoolExpiryMargin
// unless it is already later (it never shortens it). Returns false, and no
// error, if the workpool document doesn't exist.
func (s *dashboardServer) extendWorkpoolExpiry(ctx context.Context, workpoolID string, jobExpiry time.Time) (found bool, err error) {
	ref := s.fs.Collection(sprinkles.WorkpoolCollection).Doc(workpoolID)
	want := jobExpiry.Add(workpoolExpiryMargin)
	err = s.fs.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		found = true // reset on transaction retry
		snap, err := tx.Get(ref)
		if grpcstatus.Code(err) == codes.NotFound {
			found = false
			return nil
		}
		if err != nil {
			return err
		}
		if cur, err := snap.DataAt("expiry"); err == nil {
			if t, ok := cur.(time.Time); ok && !t.Before(want) {
				return nil
			}
		}
		return tx.Update(ref, []firestore.Update{{Path: "expiry", Value: want}})
	})
	return found, err
}

// retryJob puts a job's error/failed/killed tasks back to pending so they run
// again, leaving success, pending and in-flight tasks alone. If anything was
// reset it also deletes the stale job_summary.json, extends the expiry of the
// job and its tasks, and publishes job_created, on which the monitor revives
// the job's (terminal) JobSummary. JobSummary itself is never written here.
func (s *dashboardServer) retryJob(ctx context.Context, job *sprinkles.Job) (submitJobResponse, error) {
	resp := submitJobResponse{ID: job.JobID, Retried: true}

	retryable, err := sprinkles.RetryableTasks(ctx, s.fs, job.JobID)
	if err != nil {
		return resp, fmt.Errorf("listing tasks: %w", err)
	}

	// The job and its tasks get this expiry if anything is retried. Their
	// workpool has to outlive them, so extend it first: if it no longer exists
	// (or the write fails) the retry fails before anything has changed.
	newExpiry := time.Now().Add(jobExpiryTTL)
	if len(retryable) > 0 && job.WorkpoolID != "" {
		found, err := s.extendWorkpoolExpiry(ctx, job.WorkpoolID, newExpiry)
		if err != nil {
			return resp, fmt.Errorf("extending workpool expiry: %w", err)
		}
		if !found {
			return resp, fmt.Errorf("workpool %s of job %s no longer exists", job.WorkpoolID, job.JobID)
		}
	}
	// Delete the summary before touching any task: if this fails nothing has
	// changed, and if a later step fails a repeat call deletes it again.
	if len(retryable) > 0 && job.ResultPath != "" {
		gcs, err := s.gcsClient()
		if err != nil {
			return resp, fmt.Errorf("creating GCS client: %w", err)
		}
		if err := sprinkles.DeleteJobSummary(ctx, gcs, job.ResultPath); err != nil {
			return resp, err
		}
	}

	ep := sprinkles.NewEventPublisher(s.ps.Publisher("sprinkles-events"), s.fs)
	defer ep.Stop()
	n, err := sprinkles.ResetTasksToPending(ctx, s.fs, ep, retryable)
	resp.ResetTasks = n
	if err != nil {
		return resp, err
	}

	if n > 0 {
		if _, err := s.fs.Collection(sprinkles.JobCollection).Doc(job.JobID).Update(ctx, []firestore.Update{{Path: "expiry", Value: newExpiry}}); err != nil {
			return resp, fmt.Errorf("extending job expiry: %w", err)
		}
		if err := sprinkles.ExtendTaskExpiry(ctx, s.fs, job.JobID, newExpiry); err != nil {
			return resp, fmt.Errorf("extending task expiry: %w", err)
		}
	}

	// The JobSummary is not touched here: the monitor owns it, and on this
	// job_created event it recomputes a terminal summary of the retried job.
	if n > 0 {
		if err := ep.PublishJobCreated(ctx, sprinkles.JobCreatedEvent{JobID: job.JobID, WorkpoolID: job.WorkpoolID}); err != nil {
			log.Printf("dashboard: retryJob publishing job_created event %s: %v", job.JobID, err)
		}
		if snap, err := s.fs.Collection(monitor.CollectionWorkPoolSummary).Doc(job.WorkpoolID).Get(ctx); err == nil {
			if state, err := snap.DataAt("state"); err == nil && state == string(monitor.WorkPoolStatusHalted) {
				resp.Warning = fmt.Sprintf("workpool %s is halted; the retried tasks may not run if there are no workers already running.", job.WorkpoolID)
			}
		}
	}
	return resp, nil
}

// ----- POST /api/v1/job/{job_id}/retry -----

func (s *dashboardServer) handleRetryJob(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID := r.PathValue("job_id")

	snap, err := s.fs.Collection(sprinkles.JobCollection).Doc(jobID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "job not found")
			return
		}
		log.Printf("dashboard: RetryJob get %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get job")
		return
	}
	var job sprinkles.Job
	if err := snap.DataTo(&job); err != nil {
		log.Printf("dashboard: RetryJob DataTo %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to parse job")
		return
	}
	if !job.Expiry.After(time.Now()) {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "job has expired")
		return
	}
	if deleted, err := s.jobIsDeleted(ctx, jobID); err != nil {
		log.Printf("dashboard: RetryJob checking deleted %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to check job state")
		return
	} else if deleted {
		writeError(w, http.StatusConflict, "CONFLICT", "job has been deleted and cannot be retried; submit it again to create a new job")
		return
	}
	resp, err := s.retryJob(ctx, &job)
	if err != nil {
		log.Printf("dashboard: RetryJob %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to retry job")
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// ----- GET /api/v1/jobs -----

type taskCountResponse struct {
	State string `json:"state"`
	Count int    `json:"count"`
}

type labelResponse struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type jobSummaryResponse struct {
	JobID       string              `json:"job_id"`
	WorkpoolID  string              `json:"workpool_id"`
	Name        string              `json:"name"`
	CreatedAt   time.Time           `json:"created_at"`
	State       string              `json:"state"`
	Tasks       []taskCountResponse `json:"tasks"`
	Labels      []labelResponse     `json:"labels"`
	Expiry      time.Time           `json:"expiry"`
	LastUpdated time.Time           `json:"last_updated"`
}

func (s *dashboardServer) handleListJobs(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	q := r.URL.Query()

	var afterTime, beforeTime time.Time
	if v := q.Get("after"); v != "" {
		t, err := parseRFC3339(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid 'after' timestamp")
			return
		}
		afterTime = t
	}
	if v := q.Get("before"); v != "" {
		t, err := parseRFC3339(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid 'before' timestamp")
			return
		}
		beforeTime = t
	}
	workpoolID := q.Get("workpool_id")

	cq := s.fs.Collection("JobSummary").Query
	if workpoolID != "" {
		cq = cq.Where("workpool_id", "==", workpoolID)
	}
	if !afterTime.IsZero() {
		cq = cq.Where("created_at", ">", afterTime)
	}
	if !beforeTime.IsZero() {
		cq = cq.Where("created_at", "<=", beforeTime)
	}
	// Only apply server-side ordering when there is no equality filter on workpool_id;
	// combining an equality filter with an order-by requires a composite index that
	// may not exist. When filtering by workpool_id the result set is small enough to
	// sort client-side (see handleListJobs response assembly below).
	if workpoolID == "" {
		cq = cq.OrderBy("created_at", firestore.Desc)
	}

	iter := cq.Documents(ctx)
	defer iter.Stop()

	result := []jobSummaryResponse{}
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: ListJobs: %v", err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list jobs")
			return
		}
		var js monitor.JobSummary
		if err := snap.DataTo(&js); err != nil {
			log.Printf("dashboard: ListJobs DataTo: %v", err)
			continue
		}
		result = append(result, jobSummaryToResponse(&js))
	}
	if workpoolID != "" {
		slices.SortFunc(result, func(a, b jobSummaryResponse) int {
			return b.CreatedAt.Compare(a.CreatedAt)
		})
	}
	writeJSON(w, http.StatusOK, result)
}

func jobSummaryToResponse(js *monitor.JobSummary) jobSummaryResponse {
	tasks := make([]taskCountResponse, len(js.Tasks))
	for i, t := range js.Tasks {
		tasks[i] = taskCountResponse{State: t.State, Count: t.Count}
	}
	labels := make([]labelResponse, len(js.Labels))
	for i, l := range js.Labels {
		labels[i] = labelResponse{Name: l.Name, Value: l.Value}
	}
	return jobSummaryResponse{
		JobID:       js.JobID,
		WorkpoolID:  js.WorkpoolID,
		Name:        js.Name,
		CreatedAt:   js.CreatedAt,
		State:       string(js.State),
		Tasks:       tasks,
		Labels:      labels,
		Expiry:      js.Expiry,
		LastUpdated: js.LastUpdated,
	}
}

// ----- GET /api/v1/job/{job_id} -----

type jobResponse struct {
	JobID      string                    `json:"job_id"`
	Name       string                    `json:"name"`
	WorkpoolID string                    `json:"workpool_id"`
	CreatedAt  time.Time                 `json:"created_at"`
	TaskCount  int                       `json:"task_count"`
	Resources  []sprinkles.ResourceEntry `json:"resources"`
	Labels     []labelResponse           `json:"labels"`
}

func (s *dashboardServer) handleGetJob(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID := r.PathValue("job_id")
	snap, err := s.fs.Collection(sprinkles.JobCollection).Doc(jobID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "job not found")
			return
		}
		log.Printf("dashboard: GetJob %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get job")
		return
	}
	var job sprinkles.Job
	if err := snap.DataTo(&job); err != nil {
		log.Printf("dashboard: GetJob DataTo: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to parse job")
		return
	}
	labels := make([]labelResponse, len(job.Labels))
	for i, l := range job.Labels {
		labels[i] = labelResponse{Name: l.Name, Value: l.Value}
	}
	writeJSON(w, http.StatusOK, jobResponse{
		JobID:      job.JobID,
		Name:       job.Name,
		WorkpoolID: job.WorkpoolID,
		CreatedAt:  job.CreatedAt,
		TaskCount:  job.TaskCount,
		Resources:  job.Resources,
		Labels:     labels,
	})
}

// ----- POST /api/v1/job/{job_id}/labels -----

type updateJobLabelsRequest struct {
	// Set adds each label, overwriting any existing label with the same name.
	Set []sprinkles.Label `json:"set,omitempty"`
	// Remove deletes any existing label whose name matches, by name only.
	Remove []string `json:"remove,omitempty"`
}

type updateJobLabelsResponse struct {
	Labels []labelResponse `json:"labels"`
}

// applyLabelOps returns a copy of existing with each name in remove dropped,
// then each label in set applied (overwriting any existing label of the same
// name, otherwise appended).
func applyLabelOps(existing []sprinkles.Label, set []sprinkles.Label, remove []string) []sprinkles.Label {
	drop := make(map[string]bool, len(remove)+len(set))
	for _, name := range remove {
		drop[name] = true
	}
	for _, l := range set {
		drop[l.Name] = true
	}
	out := make([]sprinkles.Label, 0, len(existing)+len(set))
	for _, l := range existing {
		if !drop[l.Name] {
			out = append(out, l)
		}
	}
	out = append(out, set...)
	return out
}

func (s *dashboardServer) handleUpdateJobLabels(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID := r.PathValue("job_id")

	var req updateJobLabelsRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	for _, l := range req.Set {
		if l.Name == "" {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "'set' entries must have a non-empty 'name'")
			return
		}
	}

	jobDoc := s.fs.Collection(sprinkles.JobCollection).Doc(jobID)
	summaryDoc := s.fs.Collection("JobSummary").Doc(jobID)

	var newLabels []sprinkles.Label
	err := s.fs.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		jobSnap, err := tx.Get(jobDoc)
		if err != nil {
			return err
		}
		var job sprinkles.Job
		if err := jobSnap.DataTo(&job); err != nil {
			return err
		}

		// JobSummary mirrors Job.Labels for the job-list view (see
		// jobSummaryToResponse) but may be missing in edge cases -- read it
		// (before any writes, as Firestore transactions require) so we can
		// update it too, without failing the whole request if it's absent.
		summarySnap, summaryErr := tx.Get(summaryDoc)

		newLabels = applyLabelOps(job.Labels, req.Set, req.Remove)
		if err := tx.Update(jobDoc, []firestore.Update{{Path: "labels", Value: newLabels}}); err != nil {
			return err
		}
		if summaryErr == nil && summarySnap.Exists() {
			if err := tx.Update(summaryDoc, []firestore.Update{
				{Path: "labels", Value: toMonitorLabels(newLabels)},
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "job not found")
			return
		}
		log.Printf("dashboard: UpdateJobLabels %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to update job labels")
		return
	}

	labels := make([]labelResponse, len(newLabels))
	for i, l := range newLabels {
		labels[i] = labelResponse{Name: l.Name, Value: l.Value}
	}
	writeJSON(w, http.StatusOK, updateJobLabelsResponse{Labels: labels})
}

// ----- POST /api/v1/job/{job_id}/cancel -----

// handleCancelJob cancels a job: pending tasks are killed immediately in
// Firestore, and a kill_job broadcast is sent so workers cancel any
// claimed/running/writing tasks best-effort (see sprinkles.KillJobWithClients,
// the same mechanism the "sprinkles kill" CLI command uses). Convergence to a
// terminal state happens asynchronously via the usual JobSummary poll.
func (s *dashboardServer) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID := r.PathValue("job_id")

	if _, err := s.fs.Collection(sprinkles.JobCollection).Doc(jobID).Get(ctx); err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "job not found")
			return
		}
		log.Printf("dashboard: CancelJob get %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get job")
		return
	}

	killedPending, err := sprinkles.KillJobWithClients(ctx, s.fs, s.ps, jobID)
	if err != nil {
		log.Printf("dashboard: CancelJob %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to cancel job")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"job_id":               jobID,
		"killed_pending_tasks": killedPending,
	})
}

// ----- DELETE /api/v1/job/{job_id} -----

type deleteJobResponse struct {
	JobID string `json:"job_id"`
	State string `json:"state"`
}

// handleDeleteJob moves a job to the (final) deleted state, which removes it
// from the default job list. It is allowed only for a job that has already
// reached a terminal state on its own (success, error, failed or killed): a
// job that is pending or in progress must be cancelled and finish first. It is
// idempotent for an already-deleted job, and there is no way back from
// deleted. Nothing but the job's JobSummary state changes: the job, tasks and
// any GCS outputs are left in place until they expire.
//
// JobSummary.state is otherwise written only by the monitor, which leaves a
// deleted summary alone (see monitor.JobStatusDeleted), so this works with no
// monitor running.
func (s *dashboardServer) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID := r.PathValue("job_id")
	summaryDoc := s.fs.Collection("JobSummary").Doc(jobID)

	var conflict string
	err := s.fs.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		conflict = "" // the transaction function may be re-run
		snap, err := tx.Get(summaryDoc)
		if err != nil {
			return err
		}
		var js monitor.JobSummary
		if err := snap.DataTo(&js); err != nil {
			return err
		}
		if js.State == monitor.JobStatusDeleted {
			return nil // already deleted: nothing to do
		}
		if !monitor.CanDeleteJob(js.State) {
			conflict = fmt.Sprintf("job is %s; only a job that has finished (success, error, failed or killed) can be deleted. Cancel it and wait for it to finish first", js.State)
			return nil
		}
		// The summary only catches up with a retry once the monitor has
		// revived it, so also refuse while any task is pending or in flight.
		// Otherwise a job whose retry has just reset its tasks could be
		// deleted while still running.
		active := s.fs.Collection(sprinkles.TaskCollection).
			Where("job_id", "==", jobID).
			Where("status", "in", []any{sprinkles.StatusPending, sprinkles.StatusClaimed, sprinkles.StatusRunning, sprinkles.StatusWriting}).
			Limit(1)
		iter := tx.Documents(active)
		_, err = iter.Next()
		iter.Stop()
		if err == nil {
			conflict = "job still has pending or running tasks (a retry may be in progress); cancel it and wait for it to finish before deleting"
			return nil
		}
		if err != iterator.Done {
			return err
		}
		return tx.Update(summaryDoc, []firestore.Update{{Path: "state", Value: string(monitor.JobStatusDeleted)}})
	})
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "job not found")
			return
		}
		log.Printf("dashboard: DeleteJob %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to delete job")
		return
	}
	if conflict != "" {
		writeError(w, http.StatusConflict, "CONFLICT", conflict)
		return
	}
	writeJSON(w, http.StatusOK, deleteJobResponse{JobID: jobID, State: string(monitor.JobStatusDeleted)})
}

// ----- GET /api/v1/job/{job_id}/summary -----

func (s *dashboardServer) handleGetJobSummary(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID := r.PathValue("job_id")
	snap, err := s.fs.Collection("JobSummary").Doc(jobID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "job summary not found")
			return
		}
		log.Printf("dashboard: GetJobSummary %s: %v", jobID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get job summary")
		return
	}
	var js monitor.JobSummary
	if err := snap.DataTo(&js); err != nil {
		log.Printf("dashboard: GetJobSummary DataTo: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to parse job summary")
		return
	}
	writeJSON(w, http.StatusOK, jobSummaryToResponse(&js))
}

// ----- GET /api/v1/job/{job_id}/summary-history -----

type jobSummaryHistoryEntryResponse struct {
	JobID      string              `json:"job_id"`
	WorkpoolID string              `json:"workpool_id"`
	Timestamp  time.Time           `json:"timestamp"`
	State      string              `json:"state"`
	Tasks      []taskCountResponse `json:"tasks"`
}

func (s *dashboardServer) handleGetJobSummaryHistory(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID := r.PathValue("job_id")
	iter := s.fs.Collection("JobSummaryHistory").
		Where("job_id", "==", jobID).
		OrderBy("timestamp", firestore.Asc).
		Documents(ctx)
	defer iter.Stop()

	result := []jobSummaryHistoryEntryResponse{}
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: GetJobSummaryHistory %s: %v", jobID, err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get summary history")
			return
		}
		var h monitor.JobSummaryHistory
		if err := snap.DataTo(&h); err != nil {
			log.Printf("dashboard: GetJobSummaryHistory DataTo: %v", err)
			continue
		}
		tasks := make([]taskCountResponse, len(h.Tasks))
		for i, t := range h.Tasks {
			tasks[i] = taskCountResponse{State: t.State, Count: t.Count}
		}
		result = append(result, jobSummaryHistoryEntryResponse{
			JobID:      h.JobID,
			WorkpoolID: h.WorkpoolID,
			Timestamp:  h.Timestamp,
			State:      string(h.State),
			Tasks:      tasks,
		})
	}
	writeJSON(w, http.StatusOK, result)
}

// ----- GET /api/v1/task/{task_id} -----

// sprinkles.ResourceUsage is serialised directly rather than copied into a separate
// response struct: it carries json tags matching its firestore tags, so a
// hand-written mirror would only be a second place to forget a field.

type taskResponse struct {
	TaskID         string                   `json:"task_id"`
	TaskIndex      int                      `json:"task_index"`
	JobID          string                   `json:"job_id"`
	WorkpoolID     string                   `json:"workpool_id"`
	Status         string                   `json:"status"`
	Command        []string                 `json:"command"`
	DockerImage    string                   `json:"docker_image"`
	ResultPath     string                   `json:"result_path,omitempty"`
	LogPath        string                   `json:"log_path,omitempty"`
	OwningWorkerID string                   `json:"owning_worker_id,omitempty"`
	FailureReason  string                   `json:"failure_reason,omitempty"`
	Labels         []labelResponse          `json:"labels"`
	ExitCode       *int                     `json:"exit_code,omitempty"`
	ResourceUsage  *sprinkles.ResourceUsage `json:"resource_usage,omitempty"`
	VMConsoleURL   string                   `json:"vm_console_url,omitempty"`
	// FoundPriorResult is true when the task was not run because a successful
	// task_summary.json already existed at its result path.
	FoundPriorResult bool `json:"found_prior_result,omitempty"`
	// FilesToLocalizeManifest is the gs:// manifest the task's files to
	// localize are read from, if it has one.
	FilesToLocalizeManifest string `json:"files_to_localize_manifest,omitempty"`
}

// instanceNameRe parses the custom "project/<project>/zone/<zone>/instance/<instance>"
// format written into WorkerRecord.InstanceName (see worker.go).
var instanceNameRe = regexp.MustCompile(`^project/([^/]+)/zone/([^/]+)/instance/([^/]+)$`)

type taskSummaryResponse struct {
	TaskID        string                   `json:"task_id"`
	TaskIndex     int                      `json:"task_index"`
	Status        string                   `json:"status"`
	ExitCode      *int                     `json:"exit_code,omitempty"`
	ResourceUsage *sprinkles.ResourceUsage `json:"resource_usage,omitempty"`
}

func (s *dashboardServer) handleGetTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	taskID := r.PathValue("task_id")
	snap, err := s.fs.Collection(sprinkles.TaskCollection).Doc(taskID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "task not found")
			return
		}
		log.Printf("dashboard: GetTask %s: %v", taskID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get task")
		return
	}
	var task sprinkles.Task
	if err := snap.DataTo(&task); err != nil {
		log.Printf("dashboard: GetTask DataTo: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to parse task")
		return
	}
	labels := make([]labelResponse, len(task.Labels))
	for i, l := range task.Labels {
		labels[i] = labelResponse{Name: l.Name, Value: l.Value}
	}
	resp := taskResponse{
		TaskID:         task.TaskID,
		TaskIndex:      task.TaskIndex,
		JobID:          task.JobID,
		WorkpoolID:     task.WorkpoolID,
		Status:         task.Status,
		Command:        task.Command,
		DockerImage:    task.DockerImage,
		ResultPath:     task.ResultPath,
		LogPath:        task.LogPath,
		OwningWorkerID: task.OwningWorkerID,
		FailureReason:  task.FailureReason,
		Labels:         labels,

		FoundPriorResult:        task.FoundPriorResult,
		FilesToLocalizeManifest: task.FilesToLocalizeManifest,
	}
	// ExitCode: only include for completed tasks (terminal states record it meaningfully).
	if !sprinkles.IsActiveStatus(task.Status) && task.Status != sprinkles.StatusPending {
		ec := task.ExitCode
		resp.ExitCode = &ec
	}
	resp.ResourceUsage = task.ResourceUsage
	if task.OwningWorkerID != "" {
		if wsnap, werr := s.fs.Collection("Workers").Doc(task.OwningWorkerID).Get(ctx); werr == nil {
			var wr sprinkles.WorkerRecord
			if derr := wsnap.DataTo(&wr); derr == nil {
				if m := instanceNameRe.FindStringSubmatch(wr.InstanceName); m != nil {
					resp.VMConsoleURL = fmt.Sprintf(
						"https://console.cloud.google.com/compute/instancesDetail/zones/%s/instances/%s?project=%s",
						m[2], m[3], m[1],
					)
				}
			}
		} else if grpcstatus.Code(werr) != codes.NotFound {
			log.Printf("dashboard: GetTask %s: lookup worker %s: %v", taskID, task.OwningWorkerID, werr)
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

// ----- GET /api/v1/job/{job_id}/tasks -----

func (s *dashboardServer) handleGetJobTasks(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID := r.PathValue("job_id")
	q := r.URL.Query()

	var statusFilter []string
	if v := q.Get("status"); v != "" {
		for _, s := range strings.Split(v, ",") {
			if t := strings.TrimSpace(s); t != "" {
				statusFilter = append(statusFilter, t)
			}
		}
	}

	var updatedAfter time.Time
	if v := q.Get("updated_after"); v != "" {
		t, err := parseRFC3339(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid 'updated_after' timestamp")
			return
		}
		updatedAfter = t
	}

	cq := s.fs.Collection(sprinkles.TaskCollection).Where("job_id", "==", jobID)
	if len(statusFilter) == 1 {
		cq = cq.Where("status", "==", statusFilter[0])
	}
	if !updatedAfter.IsZero() && len(statusFilter) <= 1 {
		cq = cq.Where("last_updated", ">", updatedAfter)
	}

	iter := cq.Documents(ctx)
	defer iter.Stop()

	result := []taskSummaryResponse{}
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: GetJobTasks %s: %v", jobID, err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list tasks")
			return
		}
		var task sprinkles.Task
		if err := snap.DataTo(&task); err != nil {
			log.Printf("dashboard: GetJobTasks DataTo: %v", err)
			continue
		}
		// Apply multi-value status filter and updated_after client-side.
		if len(statusFilter) > 1 {
			matched := false
			for _, sf := range statusFilter {
				if task.Status == sf {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		if !updatedAfter.IsZero() && !task.LastUpdated.IsZero() && !task.LastUpdated.After(updatedAfter) {
			continue
		}
		entry := taskSummaryResponse{
			TaskID:    task.TaskID,
			TaskIndex: task.TaskIndex,
			Status:    task.Status,
		}
		if !sprinkles.IsActiveStatus(task.Status) && task.Status != sprinkles.StatusPending {
			ec := task.ExitCode
			entry.ExitCode = &ec
		}
		entry.ResourceUsage = task.ResourceUsage
		result = append(result, entry)
	}
	writeJSON(w, http.StatusOK, result)
}

// ----- GET /api/v1/version -----

// handleGetVersion returns the running binary's version (see dev.Version).
func (s *dashboardServer) handleGetVersion(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"version": Version})
}

// ----- GET /api/v1/config -----

// handleGetConfig returns the SprinklesConfig the backend loaded at startup,
// so the dashboard can display it (read-only).
func (s *dashboardServer) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.config)
}

// ----- GET /api/v1/metrics -----

// handleGetMetrics serves the static metric metadata table, so the dashboard
// can build its metric picker and chart labels without hardcoding the
// MetricSample field list. No Firestore/request-dependent logic -- the table
// is the same for every request.
func (s *dashboardServer) handleGetMetrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"metrics": sprinkles.MetricMetadataTable})
}

// ----- GET /api/v1/errors -----

// monitorErrorEntry is the JSON shape for one monitor.ErrorLogEntry.
type monitorErrorEntry struct {
	Timestamp time.Time `json:"timestamp"`
	Message   string    `json:"message"`
}

// handleListErrors returns recent background-poller errors recorded by the
// monitor's in-memory ErrorLog (see monitor.ErrorLog), so failures can be
// inspected from the dashboard without process log access.
func (s *dashboardServer) handleListErrors(w http.ResponseWriter, r *http.Request) {
	entries := s.errorLog.Entries()
	out := make([]monitorErrorEntry, len(entries))
	for i, e := range entries {
		out[i] = monitorErrorEntry{Timestamp: e.Timestamp, Message: e.Message}
	}
	writeJSON(w, http.StatusOK, map[string]any{"errors": out})
}

// ----- GET /api/v1/errors/latest -----

// handleLatestError returns just the timestamp of the newest recorded error
// (null if there are none), so the UI can cheaply poll for "new errors since
// you last looked" without fetching the whole log.
func (s *dashboardServer) handleLatestError(w http.ResponseWriter, r *http.Request) {
	var latest *time.Time
	if ts, ok := s.errorLog.LatestTimestamp(); ok {
		latest = &ts
	}
	writeJSON(w, http.StatusOK, map[string]any{"latest_timestamp": latest})
}

// ----- GET /api/v1/monitor/status -----

type monitorPollerStatus struct {
	Name                string     `json:"name"`
	MaxIntervalSeconds  float64    `json:"max_interval_seconds"`
	Runs                int64      `json:"runs"`
	NotificationRuns    int64      `json:"notification_runs"`
	TimerRuns           int64      `json:"timer_runs"`
	Failures            int64      `json:"failures"`
	ConsecutiveFailures int64      `json:"consecutive_failures"`
	LastStarted         *time.Time `json:"last_started"`
	LastFinished        *time.Time `json:"last_finished"`
	LastSuccess         *time.Time `json:"last_success"`
	LastDurationMs      int64      `json:"last_duration_ms"`
	LastError           string     `json:"last_error"`
	LastErrorAt         *time.Time `json:"last_error_at"`
	// LastSkipped is when the poller last skipped a run because every
	// workpool was idle; a poller that is only skipping is idle, not stalled.
	LastSkipped *time.Time       `json:"last_skipped"`
	Counters    map[string]int64 `json:"counters"`
}

type monitorStatusResponse struct {
	// Available is false when no monitor runs in this process (standalone
	// dev dashboard-backend), in which case the other fields are empty.
	Available bool                  `json:"available"`
	StartedAt *time.Time            `json:"started_at"`
	Pollers   []monitorPollerStatus `json:"pollers"`
	// FirestoreCalls counts the monitor's own Firestore traffic (the
	// dashboard's is excluded), grouped by poller, collection and op, since
	// FirestoreCallsSince.
	FirestoreCalls      []monitorFirestoreCall `json:"firestore_calls"`
	FirestoreCallsSince *time.Time             `json:"firestore_calls_since"`
}

// monitorFirestoreCall is one bucket of monitor.FirestoreCallCount. Op is one
// of get, query, aggregate, write, delete, listen, transaction or other.
// Calls is RPCs; Docs is billed document reads (an aggregate bills one read
// per 1000 index entries counted, minimum one) or documents written/deleted.
type monitorFirestoreCall struct {
	Poller     string `json:"poller"`
	Collection string `json:"collection"`
	Op         string `json:"op"`
	Calls      int64  `json:"calls"`
	Docs       int64  `json:"docs"`
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// handleGetMonitorStatus summarizes what the monitor's background pollers
// have been doing, from the monitor's in-memory PollerStats (so it resets
// when the process restarts).
func (s *dashboardServer) handleGetMonitorStatus(w http.ResponseWriter, r *http.Request) {
	resp := monitorStatusResponse{
		Pollers:        []monitorPollerStatus{},
		FirestoreCalls: []monitorFirestoreCall{},
	}
	if s.pollerStats != nil {
		snap := s.pollerStats.Snapshot()
		resp.Available = true
		resp.StartedAt = timePtr(snap.StartedAt)
		for _, p := range snap.Pollers {
			resp.Pollers = append(resp.Pollers, monitorPollerStatus{
				Name:                p.Name,
				MaxIntervalSeconds:  p.MaxInterval.Seconds(),
				Runs:                p.Runs,
				NotificationRuns:    p.NotificationRuns,
				TimerRuns:           p.TimerRuns,
				Failures:            p.Failures,
				ConsecutiveFailures: p.ConsecutiveFailures,
				LastStarted:         timePtr(p.LastStarted),
				LastFinished:        timePtr(p.LastFinished),
				LastSuccess:         timePtr(p.LastSuccess),
				LastDurationMs:      p.LastDuration.Milliseconds(),
				LastError:           p.LastError,
				LastErrorAt:         timePtr(p.LastErrorAt),
				LastSkipped:         timePtr(p.LastSkipped),
				Counters:            p.Counters,
			})
		}
	}
	if counts, since := s.pollerStats.FirestoreCalls().Snapshot(); len(counts) > 0 || !since.IsZero() {
		resp.FirestoreCallsSince = timePtr(since)
		for _, c := range counts {
			resp.FirestoreCalls = append(resp.FirestoreCalls, monitorFirestoreCall{
				Poller: c.Poller, Collection: c.Collection, Op: c.Op, Calls: c.Calls, Docs: c.Docs,
			})
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

// ----- GET /api/v1/task/{task_id}/log -----

// taskLogEntry is the unified JSON shape for both log_update and
// metric_update entries. It is a discriminated union: exactly one of Content
// or Metric is populated, according to Type.
//
// The metric payload is nested rather than flattened alongside Content so that
// a consumer can reuse one MetricSample type instead of carrying ~40 optional
// fields on the log branch.
type taskLogEntry struct {
	TaskID    string    `json:"task_id"`
	Type      string    `json:"type"`
	Timestamp time.Time `json:"timestamp"`

	// log_update
	Content string `json:"content,omitempty"`

	// metric_update
	Metric *sprinkles.MetricSample `json:"metric,omitempty"`
}

func (s *dashboardServer) handleGetTaskLog(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	taskID := r.PathValue("task_id")
	q := r.URL.Query()

	var afterTime time.Time
	if v := q.Get("after"); v != "" {
		t, err := parseRFC3339(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid 'after' timestamp")
			return
		}
		afterTime = t
	}

	typesFilter := map[string]bool{}
	if v := q.Get("types"); v != "" {
		for _, t := range strings.Split(v, ",") {
			typesFilter[strings.TrimSpace(t)] = true
		}
	}

	cq := s.fs.Collection("TaskLog").Where("task_id", "==", taskID)
	if !afterTime.IsZero() {
		cq = cq.Where("timestamp", ">", afterTime)
	}
	if len(typesFilter) == 1 {
		for t := range typesFilter {
			cq = cq.Where("type", "==", t)
		}
	}
	cq = cq.OrderBy("timestamp", firestore.Asc)

	iter := cq.Documents(ctx)
	defer iter.Stop()

	entries := []taskLogEntry{}
	var lastTimestamp time.Time
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: GetTaskLog %s: %v", taskID, err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get task log")
			return
		}

		data := snap.Data()
		entryType, _ := data["type"].(string)

		// Apply multi-value type filter client-side (Firestore only supports "in" with array literal).
		if len(typesFilter) > 1 && !typesFilter[entryType] {
			continue
		}

		entry := taskLogEntry{
			TaskID: taskID,
			Type:   entryType,
		}
		if ts, ok := data["timestamp"].(time.Time); ok {
			entry.Timestamp = ts
			lastTimestamp = ts
		}

		switch entryType {
		case "log_update":
			entry.Content, _ = data["content"].(string)
		case sprinkles.MetricUpdateEventType:
			// Skip documents written by a worker on a different metric schema.
			// Without this check an older document would decode into the
			// current struct as all zeros -- i.e. as a container that used no
			// CPU and had no memory pressure -- which is a plausible-looking
			// lie rather than a visible failure. Old documents linger for the
			// TaskLog TTL, so this is the normal case after a rollout.
			if schema, _ := data["metric_schema"].(int64); schema != int64(sprinkles.MetricSchemaCurrent) {
				log.Printf("dashboard: TaskLog/%s: skipping metric_schema=%d (want %d)",
					snap.Ref.ID, schema, sprinkles.MetricSchemaCurrent)
				continue
			}
			var ms sprinkles.MetricSample
			if err := snap.DataTo(&ms); err != nil {
				// A type mismatch here means the stored schema and this
				// binary genuinely disagree; failing loudly beats serving a
				// silently truncated sample.
				log.Printf("dashboard: TaskLog/%s: decoding metric sample: %v", snap.Ref.ID, err)
				writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "malformed metric document")
				return
			}
			entry.Metric = &ms
		}
		entries = append(entries, entry)
	}

	nextAfter := time.Now()
	if !lastTimestamp.IsZero() {
		nextAfter = lastTimestamp
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"entries":    entries,
		"next_after": nextAfter.Format(time.RFC3339Nano),
	})
}

// ----- POST /api/v1/task/{task_id}/stream -----

func (s *dashboardServer) handleStreamTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	taskID := r.PathValue("task_id")

	snap, err := s.fs.Collection(sprinkles.TaskCollection).Doc(taskID).Get(ctx)
	if err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "task not found")
			return
		}
		log.Printf("dashboard: StreamTask get %s: %v", taskID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get task")
		return
	}
	var task sprinkles.Task
	if err := snap.DataTo(&task); err != nil {
		log.Printf("dashboard: StreamTask DataTo: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to parse task")
		return
	}
	if task.OwningWorkerID == "" {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", "task has no owning worker")
		return
	}

	msg, _ := json.Marshal(map[string]string{
		"type":    "stream_task_updates",
		"task_id": taskID,
	})
	subID := fmt.Sprintf("sprinkles-worker-in-%s", task.OwningWorkerID)
	publisher := s.ps.Publisher(subID)
	defer publisher.Stop()
	res := publisher.Publish(ctx, &pubsub.Message{Data: msg})
	if _, err := res.Get(ctx); err != nil {
		log.Printf("dashboard: StreamTask publish %s: %v", taskID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to publish stream message")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ----- GET /api/v1/events -----

type eventResponse struct {
	EventID    string    `json:"event_id"`
	Type       string    `json:"type"`
	Timestamp  time.Time `json:"timestamp"`
	Expiry     time.Time `json:"expiry"`
	WorkerID   string    `json:"worker_id,omitempty"`
	WorkpoolID string    `json:"workpool_id,omitempty"`
	TaskID     string    `json:"task_id,omitempty"`
	JobID      string    `json:"job_id,omitempty"`
	OldState   string    `json:"old_state,omitempty"`
	NewState   string    `json:"new_state,omitempty"`
	// StateMessage carries the workpool_state_change message and the
	// batch_failed reason (both stored in EventRecord.StateMessage).
	StateMessage string `json:"state_message,omitempty"`
	// CleanlyTerminated is populated for worker_stopped events.
	CleanlyTerminated bool `json:"cleanly_terminated,omitempty"`
	// IncidentType is populated for workpool_incident events (see
	// monitor.IncidentType* constants, e.g. "zombie").
	IncidentType string `json:"incident_type,omitempty"`
}

func (s *dashboardServer) handleListEvents(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	q := r.URL.Query()

	var afterTime, beforeTime time.Time
	if v := q.Get("after"); v != "" {
		t, err := parseRFC3339(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid 'after' timestamp")
			return
		}
		afterTime = t
	}
	if v := q.Get("before"); v != "" {
		t, err := parseRFC3339(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid 'before' timestamp")
			return
		}
		beforeTime = t
	}

	limit := 1000
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid 'limit'")
			return
		}
		if n > 10000 {
			n = 10000
		}
		limit = n
	}

	jobID := q.Get("job_id")
	workpoolID := q.Get("workpool_id")
	taskID := q.Get("task_id")

	typesFilter := map[string]bool{}
	if v := q.Get("types"); v != "" {
		for _, t := range strings.Split(v, ",") {
			typesFilter[strings.TrimSpace(t)] = true
		}
	}

	cq := s.fs.Collection(sprinkles.EventCollection).Query
	if !afterTime.IsZero() {
		cq = cq.Where("timestamp", ">", afterTime)
	}
	if !beforeTime.IsZero() {
		cq = cq.Where("timestamp", "<=", beforeTime)
	}
	// Apply equality filters only when a single field is provided to avoid
	// requiring composite indexes for every combination.
	if jobID != "" {
		cq = cq.Where("job_id", "==", jobID)
	} else if workpoolID != "" {
		cq = cq.Where("workpool_id", "==", workpoolID)
	} else if taskID != "" {
		cq = cq.Where("task_id", "==", taskID)
	}
	sortDir := firestore.Asc
	descending := q.Get("order") == "desc"
	if descending {
		sortDir = firestore.Desc
	}
	cq = cq.OrderBy("timestamp", sortDir).Limit(limit)

	iter := cq.Documents(ctx)
	defer iter.Stop()

	events := []eventResponse{}
	var lastTimestamp time.Time
	for {
		snap, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("dashboard: ListEvents: %v", err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list events")
			return
		}
		var ev sprinkles.EventRecord
		if err := snap.DataTo(&ev); err != nil {
			log.Printf("dashboard: ListEvents DataTo: %v", err)
			continue
		}
		// Client-side filter for types (and secondary equality filters when
		// multiple ID params are supplied).
		if len(typesFilter) > 0 && !typesFilter[ev.Type] {
			continue
		}
		if workpoolID != "" && jobID != "" && ev.WorkpoolID != workpoolID {
			continue
		}
		if taskID != "" && jobID != "" && ev.TaskID != taskID {
			continue
		}
		lastTimestamp = ev.Timestamp
		events = append(events, eventResponse{
			EventID:           ev.EventID,
			Type:              ev.Type,
			Timestamp:         ev.Timestamp,
			Expiry:            ev.Expiry,
			WorkerID:          ev.WorkerID,
			WorkpoolID:        ev.WorkpoolID,
			TaskID:            ev.TaskID,
			JobID:             ev.JobID,
			OldState:          ev.OldState,
			NewState:          ev.NewState,
			StateMessage:      ev.StateMessage,
			CleanlyTerminated: ev.CleanlyTerminated,
			IncidentType:      ev.IncidentType,
		})
	}

	resp := map[string]any{"events": events}
	// next_after is a cursor for incremental forward polling (see
	// EventProvider on the frontend); it only makes sense in ascending
	// order, where the last-iterated event is also the most recent one.
	if !descending && !lastTimestamp.IsZero() {
		resp["next_after"] = lastTimestamp.Format(time.RFC3339Nano)
	}
	writeJSON(w, http.StatusOK, resp)
}

// ----- POST /api/v1/subscriptions -----

type subscriptionResponse struct {
	SubscriptionID     string `json:"subscription_id"`
	PullURL            string `json:"pull_url"`
	AckURL             string `json:"ack_url"`
	AuthorizationToken string `json:"authorization_token"`
}

func buildTypeFilter(types string) string {
	if types == "" {
		return ""
	}
	var clauses []string
	for _, t := range strings.Split(types, ",") {
		t = strings.TrimSpace(t)
		if t != "" {
			clauses = append(clauses, fmt.Sprintf(`attributes.type = "%s"`, t))
		}
	}
	return strings.Join(clauses, " OR ")
}

func (s *dashboardServer) handleCreateSubscription(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	typesParam := r.URL.Query().Get("types")
	filter := buildTypeFilter(typesParam)

	subID := newSubID()
	fullSubName := fmt.Sprintf("projects/%s/subscriptions/%s", s.project, subID)
	fullTopicName := fmt.Sprintf("projects/%s/topics/sprinkles-events", s.project)
	ttl := durationpb.New(24 * time.Hour)

	sub := &pubsubpb.Subscription{
		Name:                     fullSubName,
		Topic:                    fullTopicName,
		AckDeadlineSeconds:       10,
		MessageRetentionDuration: ttl,
		ExpirationPolicy:         &pubsubpb.ExpirationPolicy{Ttl: ttl},
	}
	if filter != "" {
		sub.Filter = filter
	}

	if _, err := s.ps.SubscriptionAdminClient.CreateSubscription(ctx, sub); err != nil {
		log.Printf("dashboard: CreateSubscription: %v", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to create subscription")
		return
	}

	token, err := s.generateSubscriberToken(ctx)
	if err != nil {
		log.Printf("dashboard: CreateSubscription token: %v", err)
		// Clean up the subscription we just created.
		_ = s.ps.SubscriptionAdminClient.DeleteSubscription(context.Background(),
			&pubsubpb.DeleteSubscriptionRequest{Subscription: fullSubName})
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to generate access token")
		return
	}

	base := fmt.Sprintf("https://pubsub.googleapis.com/v1/projects/%s/subscriptions/%s", s.project, subID)
	writeJSON(w, http.StatusOK, subscriptionResponse{
		SubscriptionID:     subID,
		PullURL:            base + ":pull",
		AckURL:             base + ":acknowledge",
		AuthorizationToken: token,
	})
}

func (s *dashboardServer) generateSubscriberToken(ctx context.Context) (string, error) {
	if s.config.SubscriberSA == "" {
		return "", fmt.Errorf("subscriber service account not configured; set SprinklesConfig.SubscriberSA")
	}
	svc, err := iamcredentials.NewService(ctx)
	if err != nil {
		return "", fmt.Errorf("creating IAM credentials service: %w", err)
	}
	name := "projects/-/serviceAccounts/" + s.config.SubscriberSA
	resp, err := svc.Projects.ServiceAccounts.GenerateAccessToken(name,
		&iamcredentials.GenerateAccessTokenRequest{
			Scope: []string{"https://www.googleapis.com/auth/pubsub"},
		}).Context(ctx).Do()
	if err != nil {
		return "", fmt.Errorf("generating access token: %w", err)
	}
	return resp.AccessToken, nil
}

// ----- POST /api/v1/subscriptions/{subscription_id}/unsubscribe -----

func (s *dashboardServer) handleDeleteSubscription(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	subID := r.PathValue("subscription_id")
	fullSubName := fmt.Sprintf("projects/%s/subscriptions/%s", s.project, subID)
	if err := s.ps.SubscriptionAdminClient.DeleteSubscription(ctx,
		&pubsubpb.DeleteSubscriptionRequest{Subscription: fullSubName}); err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "subscription not found")
			return
		}
		log.Printf("dashboard: DeleteSubscription %s: %v", subID, err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to delete subscription")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ----- command entry point -----

func runDevDashboardBackend(c *cli.Context) error {
	project := c.String("project")
	if project == "" {
		return fmt.Errorf("--project is required")
	}
	db := c.String("db")
	addr := c.String("addr")
	prefix := normalizePrefix(c.String("prefix"))

	ctx := context.Background()

	fsClient, err := firestore.NewClientWithDatabase(ctx, project, db)
	if err != nil {
		return fmt.Errorf("creating firestore client: %w", err)
	}
	defer fsClient.Close()

	psClient, err := pubsub.NewClient(ctx, project)
	if err != nil {
		return fmt.Errorf("creating pubsub client: %w", err)
	}
	defer psClient.Close()

	handler, err := NewDashboardHandler(ctx, project, fsClient, psClient, prefix, nil, nil)
	if err != nil {
		return err
	}

	log.Printf("dashboard-backend listening on %s", addr)
	return http.ListenAndServe(addr, handler)
}

// normalizePrefix cleans up a user-supplied --prefix value into the form the
// rest of this file expects: "" (serve at the root, unchanged behavior) or a
// leading-slash, no-trailing-slash path segment (e.g. "sprinkles" or
// "/sprinkles/" both become "/sprinkles").
func normalizePrefix(p string) string {
	p = strings.Trim(p, "/")
	if p == "" {
		return ""
	}
	return "/" + p
}

// NewDashboardHandler builds the dashboard-backend's HTTP handler — the REST
// API plus the embedded UI — against already-created clients, so it can be
// served on its own (runDevDashboardBackend) or alongside the monitor in a
// single process (runServe). prefix, as returned by normalizePrefix, puts
// every route (API and UI) under that path, e.g. "/sprinkles", so the whole
// app can be run behind a reverse proxy that isn't mounted at the root.
func NewDashboardHandler(
	ctx context.Context,
	project string,
	fsClient *firestore.Client,
	psClient *pubsub.Client,
	prefix string,
	errorLog *monitor.ErrorLog,
	pollerStats *monitor.PollerStats,
) (http.Handler, error) {
	config, err := loadSprinklesConfig(ctx, fsClient)
	if err != nil {
		return nil, fmt.Errorf("loading sprinkles config: %w", err)
	}

	// errorLog is nil for standalone dashboard-only runs, which have no
	// monitor process to ever populate it — an empty log is correct there,
	// not a workaround.
	if errorLog == nil {
		errorLog = monitor.NewErrorLog(monitor.DefaultErrorLogCapacity)
	}

	srv := &dashboardServer{
		project:     project,
		fs:          fsClient,
		ps:          psClient,
		config:      config,
		errorLog:    errorLog,
		pollerStats: pollerStats,
	}

	mux := http.NewServeMux()
	// handle registers an API route under prefix: pattern is a normal
	// ServeMux pattern ("METHOD /path"); prefix is spliced in before the
	// path so every API route -- and the /api/ catch-all below -- moves
	// together under the configured prefix.
	handle := func(pattern string, h http.HandlerFunc) {
		method, path, ok := strings.Cut(pattern, " ")
		if !ok {
			method, path = "", method
		}
		if method != "" {
			mux.HandleFunc(method+" "+prefix+path, h)
		} else {
			mux.HandleFunc(prefix+path, h)
		}
	}
	handle("GET /api/v1/workpools", srv.handleListWorkpools)
	handle("GET /api/v1/workpool/{workpool_id}", srv.handleGetWorkpool)
	handle("PATCH /api/v1/workpool/{workpool_id}", srv.handleUpdateWorkpool)
	handle("POST /api/v1/workpool/{workpool_id}/reset", srv.handleResetWorkpool)
	handle("POST /api/v1/workpool/{workpool_id}/terminate", srv.handleTerminateWorkpool)
	handle("GET /api/v1/workpool/{workpool_id}/batches", srv.handleListBatches)
	handle("GET /api/v1/workpool/{workpool_id}/workers", srv.handleListWorkers)
	handle("GET /api/v1/worker/{worker_id}", srv.handleGetWorker)
	handle("GET /api/v1/batch/{batch_id}", srv.handleGetBatch)
	handle("GET /api/v1/workpool/{workpool_id}/summary", srv.handleGetWorkpoolSummary)
	handle("GET /api/v1/workpool/{workpool_id}/summary-history", srv.handleGetWorkpoolSummaryHistory)
	handle("POST /api/v1/job", srv.handleSubmitJob)
	handle("GET /api/v1/jobs", srv.handleListJobs)
	handle("GET /api/v1/job/{job_id}", srv.handleGetJob)
	handle("POST /api/v1/job/{job_id}/labels", srv.handleUpdateJobLabels)
	handle("POST /api/v1/job/{job_id}/cancel", srv.handleCancelJob)
	handle("POST /api/v1/job/{job_id}/retry", srv.handleRetryJob)
	handle("DELETE /api/v1/job/{job_id}", srv.handleDeleteJob)
	handle("GET /api/v1/job/{job_id}/summary", srv.handleGetJobSummary)
	handle("GET /api/v1/job/{job_id}/summary-history", srv.handleGetJobSummaryHistory)
	handle("GET /api/v1/job/{job_id}/tasks", srv.handleGetJobTasks)
	handle("GET /api/v1/task/{task_id}", srv.handleGetTask)
	handle("GET /api/v1/task/{task_id}/log", srv.handleGetTaskLog)
	handle("GET /api/v1/version", srv.handleGetVersion)
	handle("GET /api/v1/config", srv.handleGetConfig)
	handle("GET /api/v1/metrics", srv.handleGetMetrics)
	handle("GET /api/v1/errors", srv.handleListErrors)
	handle("GET /api/v1/errors/latest", srv.handleLatestError)
	handle("GET /api/v1/monitor/status", srv.handleGetMonitorStatus)
	handle("POST /api/v1/task/{task_id}/stream", srv.handleStreamTask)
	handle("GET /api/v1/events", srv.handleListEvents)
	handle("POST /api/v1/subscriptions", srv.handleCreateSubscription)
	handle("POST /api/v1/subscriptions/{subscription_id}/unsubscribe", srv.handleDeleteSubscription)

	// Unmatched /api/... paths get a JSON 404 rather than falling through to
	// the "/" catch-all below and being served the dashboard UI's index.html.
	mux.HandleFunc(prefix+"/api/", handleAPINotFound)
	// Serve the embedded dashboard UI (built by build.sh) for everything
	// else, with an SPA fallback for client-side routes. webui.Handler
	// operates on paths relative to the app root, so strip prefix before
	// handing off to it when one is configured.
	if prefix == "" {
		mux.Handle("/", webui.Handler(prefix))
	} else {
		mux.Handle(prefix+"/", http.StripPrefix(prefix, webui.Handler(prefix)))
	}

	return corsMiddleware(apiKeyAuthMiddleware(fsClient, prefix, mux)), nil
}
