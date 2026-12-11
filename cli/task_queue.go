package sprinkles

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"cloud.google.com/go/firestore"
	"google.golang.org/api/iterator"
)

// Exported collection name constants for use by sub-packages.
const (
	JobCollection      = "Jobs"
	TaskCollection     = "Tasks"
	WorkpoolCollection = "WorkPools"
)

const jobCollection = JobCollection
const taskCollection = TaskCollection
const workpoolCollection = WorkpoolCollection

// Task status values for the active (non-terminal) states.
const (
	StatusPending = "pending"
	StatusClaimed = "claimed"
	StatusRunning = "running"
	StatusWriting = "writing"
)

// Task status values for the terminal states.
const (
	StatusSuccess = "success" // task ran to completion with exit code 0
	StatusError   = "error"   // task ran to completion with a non-zero exit code
	StatusFailed  = "failed"  // task did not run to completion (infrastructure/system failure)
	StatusKilled  = "killed"  // task was administratively terminated
)

// activeStatuses is the set of statuses from which a task can be orphaned back to
// pending. Used by the watchdog (not yet implemented) to reset tasks whose owning
// worker has stopped heartbeating.
var activeStatuses = []string{StatusClaimed, StatusRunning, StatusWriting}

// IsActiveStatus reports whether s is one of the active (non-terminal) task statuses.
func IsActiveStatus(s string) bool {
	for _, a := range activeStatuses {
		if s == a {
			return true
		}
	}
	return false
}

type ResourceEntry struct {
	Name  string  `firestore:"name" json:"name"`
	Value float64 `firestore:"value" json:"value"`
}

type Label struct {
	Name  string `firestore:"name"  json:"name"`
	Value string `firestore:"value" json:"value"`
}

type EmptyVolume struct {
	MountPoint string `firestore:"mount_point" json:"mountPoint"`
	Type       string `firestore:"type"        json:"type"`
	SizeInGB   int    `firestore:"size_in_gb"  json:"sizeInGB"`
}

// GCSMount describes a GCS bucket (or subdirectory) to mount, via GCP Batch's
// native gcsfuse-backed volume support, at MountPath inside each task
// container. GCSPath is a gs:// URL, e.g. "gs://my-bucket/some/prefix".
type GCSMount struct {
	MountPath    string   `firestore:"mount_path"    json:"mountPath"`
	GCSPath      string   `firestore:"gcs_path"      json:"gcsPath"`
	MountOptions []string `firestore:"mount_options" json:"mountOptions"`
}

// Accelerator describes a GPU accelerator type and how many of that type to
// attach to each worker VM.
type Accelerator struct {
	Type  string `firestore:"type"  json:"type"`
	Count int    `firestore:"count" json:"count"`
}

type WorkPool struct {
	WorkpoolID string `firestore:"workpool_id" json:"workpool_id"`
	// ProjectID, if set, is the GCP project the Batch jobs (and therefore the
	// worker VMs) for this workpool are created in. Empty means the project
	// the monitor was started with. The control plane (Firestore, Pub/Sub)
	// always stays in the monitor's own project.
	ProjectID   string `firestore:"project_id" json:"project_id"`
	MachineType string `firestore:"machine_type" json:"machine_type"`
	// BootDiskSizeGb/BootDiskType configure the boot disk of worker VMs.
	BootDiskSizeGb         int             `firestore:"boot_disk_size_gb" json:"boot_disk_size_gb"`
	BootDiskType           string          `firestore:"boot_disk_type" json:"boot_disk_type"`
	RootDir                string          `firestore:"root_dir" json:"root_dir"`
	SprinklesWorkerGCSPath string          `firestore:"sprinkles_worker_gcs_path" json:"sprinkles_worker_gcs_path"`
	ServiceAccount         string          `firestore:"service_account" json:"service_account"`
	Resources              []ResourceEntry `firestore:"resources" json:"resources"`
	EmptyVolumes           []EmptyVolume   `firestore:"empty_volumes" json:"empty_volumes"`
	GCSMounts              []GCSMount      `firestore:"gcs_mounts" json:"gcs_mounts"`
	Labels                 []Label         `firestore:"labels" json:"labels"`
	Expiry                 time.Time       `firestore:"expiry" json:"expiry"`
	Region                 string          `firestore:"region" json:"region"`
	Zones                  []string        `firestore:"zones" json:"zones"`
	// Accelerators lists GPU accelerator types (and counts) to attach to
	// each worker VM.
	Accelerators []Accelerator `firestore:"accelerators" json:"accelerators"`
	// ProvisionMode is the VM provisioning strategy: "spot" (default;
	// dynamic spot/standard mixing driven by the monitor's zombie-incident
	// budget), "normal" (always standard/on-demand), or "flex" (DWS Flex
	// Start, for GPU machine types with limited on-demand capacity).
	ProvisionMode string `firestore:"provision_mode" json:"provision_mode"`

	// WorkpoolSpecHash is the sha256 (hex-encoded) of the canonical JSON of
	// the WorkpoolSpec this record was created from, including Labels.
	// Computed by computeWorkpoolSpecHash (cli/dev/workpool_spec.go) at submission
	// time; the same hash (truncated) is used to derive the workpool ID
	// itself when one isn't explicitly given (see resolveWorkpoolID).
	WorkpoolSpecHash string `firestore:"workpool_spec_hash" json:"workpool_spec_hash"`

	// Provisioning parameters
	MaxWorkerCount               int `firestore:"max_worker_count" json:"max_worker_count"`
	MaxPreemptibleWorkerAttempts int `firestore:"max_preemptible_worker_attempts" json:"max_preemptible_worker_attempts"`
	MaxWorkersPerRequest         int `firestore:"max_workers_per_request" json:"max_workers_per_request"`

	// Watchdog parameters (zero value → monitor uses its own defaults)
	VMShutdownGracePeriodSec    int `firestore:"vm_shutdown_grace_period_sec" json:"vm_shutdown_grace_period_sec"`
	MaxZombiesBeforeAbort       int `firestore:"max_zombies_before_abort" json:"max_zombies_before_abort"`
	MaxConsecutiveFailedBatches int `firestore:"max_consecutive_failed_batches" json:"max_consecutive_failed_batches"`

	// LingerTimeSec is how long a leader worker keeps polling for new tasks
	// after its queue empties before exiting (0 = exit immediately). Passed
	// to newly provisioned workers as --linger.
	LingerTimeSec int `firestore:"linger_time_sec" json:"linger_time_sec"`

	// State fields (written by the monitor; stored in WorkPoolSummary collection)
	State          string    `firestore:"state" json:"state"`
	StateMessage   string    `firestore:"state_message" json:"state_message"`
	LastIncidentAt time.Time `firestore:"last_incident_at" json:"last_incident_at"`
	IncidentCount  int       `firestore:"incident_count" json:"incident_count"`
}

type Job struct {
	JobID      string          `firestore:"job_id" json:"job_id"`
	Name       string          `firestore:"name" json:"name"`
	WorkpoolID string          `firestore:"workpool_id" json:"workpool_id"`
	CreatedAt  time.Time       `firestore:"created_at" json:"created_at"`
	Expiry     time.Time       `firestore:"expiry" json:"expiry"`
	TaskCount  int             `firestore:"task_count" json:"task_count"`
	Resources  []ResourceEntry `firestore:"resources" json:"resources"`
	Labels     []Label         `firestore:"labels" json:"labels"`
	// ResultPath, if set, is the GCS "directory" prefix the monitor writes a
	// job_summary.json file to once every task in the job reaches a terminal
	// state. Mirrors Task.ResultPath's convention. Empty means no summary is
	// written.
	ResultPath string `firestore:"result_path" json:"result_path,omitempty"`
}

// EnvVar is an environment variable set for a task's command.
type EnvVar struct {
	Name  string `firestore:"name"  json:"name"`
	Value string `firestore:"value" json:"value"`
}

// EnvList renders env as NAME=VALUE strings, in order.
func EnvList(env []EnvVar) []string {
	out := make([]string, len(env))
	for i, e := range env {
		out[i] = e.Name + "=" + e.Value
	}
	return out
}

type FileToLocalize struct {
	Source       string `firestore:"source"        json:"source"`
	Destination  string `firestore:"destination"   json:"destination"`
	IsExecutable bool   `firestore:"is_executable" json:"is_executable"`
}

// ResourceUsage summarises the resources consumed by a single task execution.
//
// It is built from the metrics poller's final sample, taken after the
// container exits but before it is removed. Because the cgroup counters it
// reads are cumulative, this summary captures the whole run including whatever
// happened between the last periodic sample and exit.
//
// The container_* fields carry exactly the same names as in MetricSample, so
// the final summary and the last periodic sample are directly comparable.
// Any value that could not be collected is a nil pointer, omitted from both
// the JSON and Firestore encodings -- the same convention MetricSample uses,
// deliberately distinct from a genuine zero: a container whose cgroup had
// already been torn down reports these fields absent, not "used no CPU".
type ResourceUsage struct {
	StartTime      time.Time `firestore:"start_time" json:"start_time"`
	EndTime        time.Time `firestore:"end_time" json:"end_time"`
	ElapsedSeconds float64   `firestore:"elapsed_seconds" json:"elapsed_seconds"`
	ExitCode       int       `firestore:"exit_code" json:"exit_code"`
	OOMKilled      bool      `firestore:"oom_killed" json:"oom_killed"`

	// ContainerMemoryOOMKillCount counts OOM-killed processes in the cgroup,
	// including children. OOMKilled above only reflects the main process, so a
	// task whose worker child was OOM-killed shows up here and nowhere else.
	ContainerMemoryOOMKillCount *int64 `firestore:"container_memory_oom_kill_count,omitempty" json:"container_memory_oom_kill_count,omitempty"`

	ContainerCPUUsageUSec        *int64 `firestore:"container_cpu_usage_usec,omitempty" json:"container_cpu_usage_usec,omitempty"`
	ContainerCPUUserUSec         *int64 `firestore:"container_cpu_user_usec,omitempty" json:"container_cpu_user_usec,omitempty"`
	ContainerCPUSystemUSec       *int64 `firestore:"container_cpu_system_usec,omitempty" json:"container_cpu_system_usec,omitempty"`
	ContainerCPUThrottledUSec    *int64 `firestore:"container_cpu_throttled_usec,omitempty" json:"container_cpu_throttled_usec,omitempty"`
	ContainerCPUThrottledPeriods *int64 `firestore:"container_cpu_throttled_periods,omitempty" json:"container_cpu_throttled_periods,omitempty"`

	ContainerMemoryPeakBytes          *int64 `firestore:"container_memory_peak_bytes,omitempty" json:"container_memory_peak_bytes,omitempty"`
	ContainerMemoryLimitBytes         *int64 `firestore:"container_memory_limit_bytes,omitempty" json:"container_memory_limit_bytes,omitempty"`
	ContainerMemoryMajorFaults        *int64 `firestore:"container_memory_major_faults,omitempty" json:"container_memory_major_faults,omitempty"`
	ContainerMemoryWorkingsetRefaults *int64 `firestore:"container_memory_workingset_refaults,omitempty" json:"container_memory_workingset_refaults,omitempty"`

	// Stall totals are cumulative microseconds from the cgroup's PSI files.
	// container_io_stall_* is the answer to "how long was this task blocked on
	// I/O"; container_cpu_stall_* catches a task starved by an oversubscribed
	// host; container_memory_stall_* separates thrashing near the memory limit
	// from a slow disk.
	ContainerCPUStallSomeUSec    *int64 `firestore:"container_cpu_stall_some_usec,omitempty" json:"container_cpu_stall_some_usec,omitempty"`
	ContainerCPUStallFullUSec    *int64 `firestore:"container_cpu_stall_full_usec,omitempty" json:"container_cpu_stall_full_usec,omitempty"`
	ContainerMemoryStallSomeUSec *int64 `firestore:"container_memory_stall_some_usec,omitempty" json:"container_memory_stall_some_usec,omitempty"`
	ContainerMemoryStallFullUSec *int64 `firestore:"container_memory_stall_full_usec,omitempty" json:"container_memory_stall_full_usec,omitempty"`
	ContainerIOStallSomeUSec     *int64 `firestore:"container_io_stall_some_usec,omitempty" json:"container_io_stall_some_usec,omitempty"`
	ContainerIOStallFullUSec     *int64 `firestore:"container_io_stall_full_usec,omitempty" json:"container_io_stall_full_usec,omitempty"`

	ContainerIOReadBytes  *int64 `firestore:"container_io_read_bytes,omitempty" json:"container_io_read_bytes,omitempty"`
	ContainerIOWriteBytes *int64 `firestore:"container_io_write_bytes,omitempty" json:"container_io_write_bytes,omitempty"`
	ContainerIOReadOps    *int64 `firestore:"container_io_read_ops,omitempty" json:"container_io_read_ops,omitempty"`
	ContainerIOWriteOps   *int64 `firestore:"container_io_write_ops,omitempty" json:"container_io_write_ops,omitempty"`

	ContainerPidsPeak *int64 `firestore:"container_pids_peak,omitempty" json:"container_pids_peak,omitempty"`
}

type Task struct {
	JobID       string   `firestore:"job_id" json:"job_id"`
	TaskID      string   `firestore:"task_id" json:"task_id"`
	TaskIndex   int      `firestore:"task_index" json:"task_index"`
	WorkpoolID  string   `firestore:"workpool_id" json:"workpool_id"`
	Status      string   `firestore:"status" json:"status"`
	Command     []string `firestore:"command" json:"command"`
	DockerImage string   `firestore:"docker_image" json:"docker_image"`
	ResultPath  string   `firestore:"result_path" json:"result_path"`
	LogPath     string   `firestore:"log_path" json:"log_path"`
	// Files to localize can be given inline (FilesToLocalize), as a manifest in cloud storage
	// (FilesToLocalizeManifest), or both; the worker localizes the union. Inline is fine for a
	// small number of files, but a large list should be written to cloud storage as a manifest
	// because Firestore caps a document at 1 MiB.
	FilesToLocalizeManifest string           `firestore:"files_to_localize_manifest" json:"files_to_localize_manifest,omitempty"`
	FilesToLocalize         []FileToLocalize `firestore:"files_to_localize" json:"files_to_localize,omitempty"`
	// ResultIncludePatterns and ResultExcludePatterns select which files under the work dir
	// are uploaded to ResultPath after the command exits (see ShouldUploadResult). They are
	// copied onto each task at submission, resolved from the job-level defaults, because a
	// worker only sees the task. Empty include means DefaultResultIncludePatterns.
	ResultIncludePatterns []string `firestore:"result_include_patterns" json:"result_include_patterns,omitempty"`
	ResultExcludePatterns []string `firestore:"result_exclude_patterns" json:"result_exclude_patterns,omitempty"`
	// Env is set in the task's container (or process, when the worker runs with --no-docker).
	Env            []EnvVar       `firestore:"env" json:"env,omitempty"`
	Labels         []Label        `firestore:"labels" json:"labels"`
	OwningWorkerID string         `firestore:"owning_worker_id" json:"owning_worker_id"`
	FailureReason  string         `firestore:"failure_reason" json:"failure_reason,omitempty"`
	ExitCode       int            `firestore:"exit_code" json:"exit_code"`
	ResourceUsage  *ResourceUsage `firestore:"resource_usage" json:"resource_usage,omitempty"`
	// FoundPriorResult is true only when the worker adopted an existing
	// task_summary.json (exit_code == 0) at ResultPath instead of running the task.
	FoundPriorResult bool      `firestore:"found_prior_result" json:"found_prior_result,omitempty"`
	// LastUpdated is always the Firestore server time of the last write to this
	// document. Never set it from a client clock: leave it zero when writing a
	// Task struct (the serverTimestamp tag fills it in), and write
	// firestore.ServerTimestamp in any Update. See "last_updated invariant" in
	// docs/design/datamodel.md.
	LastUpdated time.Time `firestore:"last_updated,serverTimestamp" json:"last_updated"`
	Expiry      time.Time `firestore:"expiry" json:"expiry"`
}

// Names of the summary files written under a job's / task's ResultPath.
const (
	JobSummaryFile  = "job_summary.json"
	TaskSummaryFile = "task_summary.json"
)

// TaskSummary is the JSON document the worker writes to
// <Task.ResultPath>/task_summary.json as the last upload of a completed run.
// ExitCode == 0 means the task completed successfully; the worker consults it
// to avoid re-running a task whose result already exists.
type TaskSummary struct {
	ExitCode   int       `json:"exit_code"`
	FinishedAt time.Time `json:"finished_at"`
}

type TaskQueue interface {
	GetFirstPendingTask(ctx context.Context, workpoolID string) (*Task, error)
	GetJob(ctx context.Context, jobID string) (*Job, error)
	ListTasksForJob(ctx context.Context, jobID string) ([]*Task, error)
	GetWorkPool(ctx context.Context, workpoolID string) (*WorkPool, error)
	ClaimTask(ctx context.Context, jobID string, workerID string) (*Task, error)
	// The methods below that take a workerID are the worker's writes to a task
	// it claimed. Each one only applies if the task's owning_worker_id is
	// still workerID, and returns ErrTaskNotOwned otherwise. A task stops
	// being owned when task recovery resets it to pending (the worker was
	// marked zombie) and possibly another worker has claimed it since; the
	// worker must then drop the task rather than overwrite its state.
	UpdateState(ctx context.Context, taskID, workerID string, oldState string, newState string) error
	RecordError(ctx context.Context, taskID, workerID string, exitCode int) error
	RecordFailed(ctx context.Context, taskID, workerID string, failureReason string) error
	// RecordKilled marks a task as killed. With workerID == "" (the kill CLI)
	// the task must still be pending — this handles the race where a task is
	// claimed between the CLI's query and the kill — and an error is returned
	// otherwise. With a workerID (the worker) the task must still be owned by
	// that worker, or ErrTaskNotOwned is returned.
	RecordKilled(ctx context.Context, taskID, workerID string) error
	// RecordResourceUsage persists a ResourceUsage summary. Best-effort: callers
	// should log but not fail on error.
	RecordResourceUsage(ctx context.Context, taskID, workerID string, ru *ResourceUsage) error
	// RecordPriorResultSuccess moves a claimed task directly to success and
	// sets FoundPriorResult, for a task whose task_summary.json already
	// reports exit_code 0.
	RecordPriorResultSuccess(ctx context.Context, taskID, workerID string) error
}

// ErrTaskNotOwned is returned by the worker's task writes when the task is no
// longer owned by that worker (see TaskQueue).
var ErrTaskNotOwned = errors.New("task is no longer owned by this worker")

type FirestoreTaskQueue struct {
	fs        *firestore.Client
	publisher *EventPublisher
}

func NewFirestoreTaskQueue(fs *firestore.Client, publisher *EventPublisher) *FirestoreTaskQueue {
	return &FirestoreTaskQueue{fs: fs, publisher: publisher}
}

func (q *FirestoreTaskQueue) taskDoc(taskID string) *firestore.DocumentRef {
	return q.fs.Collection(taskCollection).Doc(taskID)
}

// GetFirstPendingTask returns the first pending task in the given workpool, or nil if none exist.
func (q *FirestoreTaskQueue) GetFirstPendingTask(ctx context.Context, workpoolID string) (*Task, error) {
	iter := q.fs.Collection(taskCollection).
		Where("workpool_id", "==", workpoolID).
		Where("status", "==", StatusPending).
		Limit(1).
		Documents(ctx)
	defer iter.Stop()

	doc, err := iter.Next()
	if err == iterator.Done {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var task Task
	if err := doc.DataTo(&task); err != nil {
		return nil, err
	}
	return &task, nil
}

// GetJob fetches a job by ID.
func (q *FirestoreTaskQueue) GetJob(ctx context.Context, jobID string) (*Job, error) {
	doc, err := q.fs.Collection(jobCollection).Doc(jobID).Get(ctx)
	if err != nil {
		return nil, err
	}
	var job Job
	if err := doc.DataTo(&job); err != nil {
		return nil, err
	}
	return &job, nil
}

// ListTasksForJob returns every task belonging to the given job.
func (q *FirestoreTaskQueue) ListTasksForJob(ctx context.Context, jobID string) ([]*Task, error) {
	iter := q.fs.Collection(taskCollection).
		Where("job_id", "==", jobID).
		Documents(ctx)
	defer iter.Stop()

	var tasks []*Task
	for {
		doc, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, err
		}
		var task Task
		if err := doc.DataTo(&task); err != nil {
			return nil, err
		}
		tasks = append(tasks, &task)
	}
	return tasks, nil
}

// GetWorkPool fetches a workpool by ID.
func (q *FirestoreTaskQueue) GetWorkPool(ctx context.Context, workpoolID string) (*WorkPool, error) {
	doc, err := q.fs.Collection(workpoolCollection).Doc(workpoolID).Get(ctx)
	if err != nil {
		return nil, err
	}
	var wp WorkPool
	if err := doc.DataTo(&wp); err != nil {
		return nil, err
	}
	return &wp, nil
}

// JobSummaryOutput is the JSON document written to Job.ResultPath once a job
// reaches a terminal state: the job record plus its full task list and
// workpool config.
type JobSummaryOutput struct {
	Job
	Tasks    []*Task   `json:"tasks"`
	Workpool *WorkPool `json:"workpool"`
}

// ClaimTask atomically claims a pending task from the given job for the given worker.
// It fetches up to 100 pending tasks, shuffles them to reduce contention, and retries
// until a claim succeeds or no pending tasks remain.
func (q *FirestoreTaskQueue) ClaimTask(ctx context.Context, jobID string, workerID string) (*Task, error) {
	for {
		docs, err := q.fs.Collection(taskCollection).
			Where("job_id", "==", jobID).
			Where("status", "==", StatusPending).
			Limit(100).
			Documents(ctx).
			GetAll()
		if err != nil {
			return nil, err
		}
		if len(docs) == 0 {
			return nil, nil
		}

		rand.Shuffle(len(docs), func(i, j int) { docs[i], docs[j] = docs[j], docs[i] })

		for _, snap := range docs {
			var claimed *Task
			err := q.fs.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
				doc, err := tx.Get(snap.Ref)
				if err != nil {
					return err
				}
				var t Task
				if err := doc.DataTo(&t); err != nil {
					return err
				}
				if t.Status != StatusPending {
					return nil
				}
				t.Status = StatusClaimed
				t.OwningWorkerID = workerID
				t.LastUpdated = time.Time{} // zero: the serverTimestamp tag stamps it on Set
				claimed = &t
				return tx.Set(snap.Ref, t)
			})
			if err != nil {
				return nil, err
			}
			if claimed != nil {
				if err := q.publisher.PublishTaskStateUpdate(ctx, claimed.TaskID, claimed.JobID, StatusPending, StatusClaimed); err != nil {
					return nil, err
				}
				return claimed, nil
			}
		}
		// All 100 candidates were claimed by other workers; try another batch.
	}
}

// updateTaskIf applies updates to a task in a transaction, but only if check
// accepts the task's current state. It returns the task's status before the
// update and its job ID (for the task_state_update event).
func (q *FirestoreTaskQueue) updateTaskIf(ctx context.Context, taskID string, check func(t *Task) error, updates []firestore.Update) (oldState, jobID string, err error) {
	err = q.fs.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		doc, err := tx.Get(q.taskDoc(taskID))
		if err != nil {
			return err
		}
		var t Task
		if err := doc.DataTo(&t); err != nil {
			return err
		}
		if err := check(&t); err != nil {
			return err
		}
		oldState, jobID = t.Status, t.JobID
		return tx.Update(q.taskDoc(taskID), updates)
	})
	return oldState, jobID, err
}

// ownedBy returns a check for updateTaskIf that requires the task to still be
// owned by workerID. Every transition out of an active state clears the owner
// and ClaimTask sets a new one, so "still owned by me" means the task is still
// active and still this worker's.
func ownedBy(workerID string) func(t *Task) error {
	return func(t *Task) error {
		if t.OwningWorkerID != workerID {
			return fmt.Errorf("task %s (status=%s, owner=%q, expected %q): %w", t.TaskID, t.Status, t.OwningWorkerID, workerID, ErrTaskNotOwned)
		}
		return nil
	}
}

// UpdateState transitions a task the worker owns to newState. It clears
// owning_worker_id when moving out of an active state (i.e. when newState is
// not claimed/running/writing).
func (q *FirestoreTaskQueue) UpdateState(ctx context.Context, taskID, workerID string, oldState string, newState string) error {
	updates := []firestore.Update{{Path: "status", Value: newState}, {Path: "last_updated", Value: firestore.ServerTimestamp}}
	if !IsActiveStatus(newState) {
		updates = append(updates, firestore.Update{Path: "owning_worker_id", Value: ""})
	}
	_, jobID, err := q.updateTaskIf(ctx, taskID, ownedBy(workerID), updates)
	if err != nil {
		return err
	}
	return q.publisher.PublishTaskStateUpdate(ctx, taskID, jobID, oldState, newState)
}

// RecordError marks a task as completed with a non-zero exit code. The process
// ran to completion but reported failure via its exit code.
func (q *FirestoreTaskQueue) RecordError(ctx context.Context, taskID, workerID string, exitCode int) error {
	oldState, jobID, err := q.updateTaskIf(ctx, taskID, ownedBy(workerID), []firestore.Update{
		{Path: "status", Value: StatusError},
		{Path: "exit_code", Value: exitCode},
		{Path: "owning_worker_id", Value: ""},
		{Path: "last_updated", Value: firestore.ServerTimestamp},
	})
	if err != nil {
		return err
	}
	return q.publisher.PublishTaskStateUpdate(ctx, taskID, jobID, oldState, StatusError)
}

// RecordKilled marks a task as killed. See TaskQueue for the meaning of
// workerID == "".
func (q *FirestoreTaskQueue) RecordKilled(ctx context.Context, taskID, workerID string) error {
	check := ownedBy(workerID)
	if workerID == "" {
		check = func(t *Task) error {
			if t.Status != StatusPending {
				return fmt.Errorf("task %s is no longer pending (status=%s); skipping kill", taskID, t.Status)
			}
			return nil
		}
	}
	oldState, jobID, err := q.updateTaskIf(ctx, taskID, check, []firestore.Update{
		{Path: "status", Value: StatusKilled},
		{Path: "owning_worker_id", Value: ""},
		{Path: "last_updated", Value: firestore.ServerTimestamp},
	})
	if err != nil {
		return err
	}
	return q.publisher.PublishTaskStateUpdate(ctx, taskID, jobID, oldState, StatusKilled)
}

// RecordResourceUsage persists a ResourceUsage summary for the given task.
// It is best-effort: callers should log but not fail on error.
func (q *FirestoreTaskQueue) RecordResourceUsage(ctx context.Context, taskID, workerID string, ru *ResourceUsage) error {
	_, _, err := q.updateTaskIf(ctx, taskID, ownedBy(workerID), []firestore.Update{
		{Path: "resource_usage", Value: ru},
		{Path: "last_updated", Value: firestore.ServerTimestamp},
	})
	return err
}

// RecordPriorResultSuccess marks a claimed task as successful without having
// run it, because a previous run's task_summary.json (exit_code 0) was found at
// its ResultPath.
func (q *FirestoreTaskQueue) RecordPriorResultSuccess(ctx context.Context, taskID, workerID string) error {
	oldState, jobID, err := q.updateTaskIf(ctx, taskID, ownedBy(workerID), []firestore.Update{
		{Path: "status", Value: StatusSuccess},
		{Path: "found_prior_result", Value: true},
		{Path: "owning_worker_id", Value: ""},
		{Path: "last_updated", Value: firestore.ServerTimestamp},
	})
	if err != nil {
		return err
	}
	return q.publisher.PublishTaskStateUpdate(ctx, taskID, jobID, oldState, StatusSuccess)
}

// RecordFailed marks a task as failed due to an infrastructure or system error.
// The task did not run to completion. failureReason describes what went wrong.
func (q *FirestoreTaskQueue) RecordFailed(ctx context.Context, taskID, workerID string, failureReason string) error {
	oldState, jobID, err := q.updateTaskIf(ctx, taskID, ownedBy(workerID), []firestore.Update{
		{Path: "status", Value: StatusFailed},
		{Path: "owning_worker_id", Value: ""},
		{Path: "failure_reason", Value: failureReason},
		{Path: "last_updated", Value: firestore.ServerTimestamp},
	})
	if err != nil {
		return err
	}
	return q.publisher.PublishTaskStateUpdate(ctx, taskID, jobID, oldState, StatusFailed)
}
