package sprinkles

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"cloud.google.com/go/compute/metadata"
	"cloud.google.com/go/firestore"
	"cloud.google.com/go/pubsub/v2"
	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/storage"
	"github.com/broadinstitute/sprinkles/gcsurl"
	"github.com/google/uuid"
	"github.com/urfave/cli"
	"google.golang.org/api/option"
)

const heartbeatPeriod = 1 * time.Minute

// HeartbeatTTL is how far ahead of now each heartbeat pushes
// heartbeat_expiry. It is a multiple of heartbeatPeriod so a late tick or a
// slow/failed Firestore write doesn't make a live worker look expired — task
// recovery would otherwise mark it zombie and reset its tasks out from under it.
const HeartbeatTTL = 3 * heartbeatPeriod

const workerOutTopic = "sprinkles-events"
const workerInTopic = "sprinkles-worker-in"
const workerCollection = "Workers"
const dockerExecutable = "/usr/bin/docker"
const dockerCredentialGCRExecutable = "/usr/local/bin/docker-credential-gcr"

// DockerExecutable is exported so callers outside this package (e.g.
// "sprinkles dev test-profile-command") exec the same docker binary
// production workers use.
const DockerExecutable = dockerExecutable

type WorkerRecord struct {
	WorkerID        string    `firestore:"worker_id"`
	WorkpoolID      string    `firestore:"workpool_id"`
	BatchID         string    `firestore:"batch_id"`
	InstanceName    string    `firestore:"instance_name"`
	Status          string    `firestore:"status"`
	Expiry          time.Time `firestore:"expiry"`
	HeartbeatExpiry time.Time `firestore:"heartbeat_expiry"`
}

// errWorkerEvicted is returned by mainLoop when the worker stopped because its
// record is no longer "started" (see heartbeatOnce).
var errWorkerEvicted = errors.New("worker record is no longer started (marked zombie by task recovery?); stopping")

// heartbeatOnce extends the worker's heartbeat_expiry, but only if its record
// still has status "started". It returns alive=false, without writing, if the
// status is anything else. The usual cause is task recovery marking the worker
// "zombie" after missed heartbeats; by then the monitor has reset (or is
// resetting) the worker's tasks to pending, so the worker must stop rather
// than carry on and race other workers for those tasks. This runs as a
// transaction, and the monitor's MarkZombie checks the expiry in a
// transaction too, so either the heartbeat lands first (and the worker isn't
// marked) or the mark lands first (and the worker learns of it here).
func heartbeatOnce(ctx context.Context, fsClient *firestore.Client, doc *firestore.DocumentRef) (alive bool, err error) {
	err = fsClient.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		alive = false // reset on transaction retry
		snap, err := tx.Get(doc)
		if err != nil {
			return err
		}
		var w WorkerRecord
		if err := snap.DataTo(&w); err != nil {
			return err
		}
		if w.Status != "started" {
			log.Printf("heartbeat: worker status is %q, not \"started\"", w.Status)
			return nil
		}
		alive = true
		return tx.Update(doc, []firestore.Update{
			{Path: "heartbeat_expiry", Value: time.Now().Add(HeartbeatTTL)},
		})
	})
	return alive, err
}

// runHeartbeat calls heartbeatOnce every heartbeatPeriod until ctx is done.
// If the worker's record is no longer "started" it calls onEvicted and stops.
// A failed write is only logged: HeartbeatTTL leaves room for a few misses.
func runHeartbeat(ctx context.Context, fsClient *firestore.Client, doc *firestore.DocumentRef, onEvicted func()) {
	ticker := time.NewTicker(heartbeatPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			alive, err := heartbeatOnce(ctx, fsClient, doc)
			if err != nil {
				log.Printf("heartbeat update failed: %v", err)
				continue
			}
			if !alive {
				log.Printf("heartbeat: %v", errWorkerEvicted)
				onEvicted()
				return
			}
			log.Printf("heartbeat updated")
		}
	}
}

func parseResources(s string) (*Resources, error) {
	r := NewResources()
	if s == "" {
		s = "slots=1"
	}
	for part := range strings.SplitSeq(s, ",") {
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid resource %q: expected name=value", part)
		}
		v, err := strconv.ParseFloat(kv[1], 64)
		if err != nil {
			return nil, fmt.Errorf("invalid resource value %q: %w", kv[1], err)
		}
		r.Set(kv[0], v)
	}
	return &r, nil
}

func runWorker(c *cli.Context) error {
	project := c.String("project")
	db := c.String("db")
	workpoolID := c.String("workpool")
	noGCP := c.Bool("no-gcp")
	noDocker := c.Bool("no-docker")
	useGPU := c.Bool("gpu")
	bindMounts := c.StringSlice("bind-mount")
	workDirParent := c.String("work-dir")

	if project == "" {
		return fmt.Errorf("--project is required")
	}
	if workpoolID == "" {
		return fmt.Errorf("--workpool is required")
	}

	resources, err := parseResources(c.String("resources"))
	if err != nil {
		return fmt.Errorf("--resources: %w", err)
	}

	workerID := uuid.New().String()
	log.Printf("Starting worker %s in workpool %s", workerID, workpoolID)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	batchID := c.String("batch")
	lingerTime := time.Duration(c.Int("linger")) * time.Second
	streamLogs := c.Bool("stream")

	ws, err := startWorker(ctx, project, db, workerID, workpoolID, batchID, noGCP, noDocker, streamLogs, useGPU, bindMounts, workDirParent, lingerTime)
	if err != nil {
		return err
	}
	defer ws.cleanup()

	// Main poll loop
	if err := ws.mainLoop(ctx, resources); err != nil {
		if !errors.Is(err, errWorkerEvicted) {
			panic(fmt.Sprintf("Internal error in mainLoop: %v", err))
		}
		// Exit 0: the monitor has already accounted for this worker (marked
		// it zombie, reset its tasks, recorded an incident).
		log.Printf("Worker %s: %v", workerID, err)
	}

	log.Printf("Shutting down worker %s", workerID)
	cancel()

	ws.shutdown()

	log.Printf("Worker %s stopped", ws.workerID)
	return nil
}

type taskCompletion struct {
	taskID    string
	resources Resources
	err       error
}

func executeTask(task *Task, resources Resources, completions chan<- taskCompletion, executeTaskCallback func(task *Task) error) {
	log.Printf("Stub: executing: %v", task)
	go func() {
		err := executeTaskCallback(task)
		log.Printf("%s: executeTaskCompleted with err=%v, queueing result for downstream", task.TaskID, err)
		completions <- taskCompletion{taskID: task.TaskID, resources: resources, err: err}
	}()
}

func executeDockerCommand(ctx context.Context, imageName string, command []string, env []string, workDir string, extraDockerArgs []string, tel *TaskEventLog) (*ResourceUsage, error) {
	if err := defaultDockerRegistryAuth.ensure(registryHostFromImage(imageName)); err != nil {
		return nil, fmt.Errorf("configuring docker registry auth for %s: %w", imageName, err)
	}

	containerName := "sprinkles-" + uuid.New().String()[:8]

	// Register the container before starting it. The metrics poller is already
	// running concurrently with the blocking cmd.Run below, but until now it
	// had no way to tell which container belonged to it; resolution of the
	// container's cgroup is lazy and retried, so registering a name that does
	// not exist yet is expected.
	tel.SetContainer(containerName)

	args := append([]string{"run", "--name", containerName, "-w", workDir}, extraDockerArgs...)
	// Pass each task variable by name only ("-e NAME"); docker reads the value
	// from its own environment (cmd.Env below). This keeps values out of argv,
	// which is logged here and visible in the process list.
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		args = append(args, "-e", name)
	}
	args = append(args, imageName)
	args = append(args, command...)

	log.Printf("Executing docker: %s %s", dockerExecutable, strings.Join(args, " "))

	cmd := exec.CommandContext(ctx, dockerExecutable, args...)
	// Task variables come last so they override the worker's own environment.
	cmd.Env = append(dockerRunEnv(), env...)

	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = pw

	pipeErrCh := make(chan error, 1)
	go func() {
		buf := make([]byte, 4096*10)
		for {
			n, err := pr.Read(buf)
			if n > 0 {
				if writeErr := tel.WriteOutput(string(buf[:n])); writeErr != nil {
					pr.CloseWithError(writeErr)
					pipeErrCh <- writeErr
					return
				}
			}
			if err == io.EOF {
				pipeErrCh <- nil
				return
			}
			if err != nil {
				pipeErrCh <- err
				return
			}
		}
	}()

	runErr := cmd.Run()
	pw.Close()
	pipeErr := <-pipeErrCh

	// Take the final metric sample while the container still exists: docker rm
	// destroys its cgroup. The counters read here are cumulative, so this is
	// also what closes the gap between the last periodic sample and exit --
	// and for a task too short to have been sampled at all, it is the only
	// sample there will be.
	final := tel.TriggerFinalSample()
	ru := buildResourceUsage(containerName, final)
	if msg := oomMessage(ru); msg != "" {
		// Written after the container's output has drained, so it lands at the
		// end of the task log.
		if err := tel.WriteOutput("\n" + msg); err != nil {
			log.Printf("writing OOM note to task log: %v", err)
		}
	}
	if rmOut, rmErr := exec.Command(dockerExecutable, "rm", "-f", containerName).CombinedOutput(); rmErr != nil {
		log.Printf("docker rm %s: %v: %s", containerName, rmErr, rmOut)
	}

	if runErr != nil {
		return ru, fmt.Errorf("could not run docker command (%s): %w", strings.Join(args, " "), runErr)
	}
	return ru, pipeErr
}

type WorkerLoopConfig struct {
	WorkpoolID            string
	WorkerID              string
	Queue                 TaskQueue
	Resources             *Resources
	TransferClient        TransferClient
	WorkDirParent         string
	BindMounts            []string
	UseGPU                bool
	Registry              *taskRegistry
	FSClient              *firestore.Client
	ExecuteDockerCommand  func(ctx context.Context, imageName string, command []string, env []string, workDir string, extraDockerArgs []string, tel *TaskEventLog) (*ResourceUsage, error)
	LingerTime            time.Duration
	StartStreamingAtStart bool
}

// ErrTaskKilled is returned by the task callback when a task was cancelled via a kill_job message.
var ErrTaskKilled = errors.New("task killed")

// ErrPriorResultFound is returned by the task callback when a task_summary.json
// with exit_code 0 already exists at the task's ResultPath, so the task was not run.
var ErrPriorResultFound = errors.New("prior successful result found")

const UnknownLeader = 0
const IsLeader = 1
const IsNotLeader = 2

func getPendingTask(ctx context.Context, lingerTime time.Duration, WorkpoolID string, Queue TaskQueue, isLeader func() bool) (*Task, error) {
	lingerDeadline := time.Now().Add(lingerTime)
	leaderStatus := UnknownLeader

	for {
		// first, find a job which has at least one task
		pendingTask, err := Queue.GetFirstPendingTask(ctx, WorkpoolID)
		if err != nil {
			return nil, fmt.Errorf("getting first pending task: %w", err)
		}

		if pendingTask != nil {
			return pendingTask, nil
		}

		// if we're the leader linger, if we're not, exit loop immediately
		if leaderStatus == UnknownLeader {
			if lingerTime == 0 {
				// if the linger time is 0, then it doesn't matter if we're the leader
				// or not. Skip the check. This is really this way to make it make writing
				// a unit test slightly easier
				leaderStatus = IsNotLeader
			} else if isLeader() {
				leaderStatus = IsLeader
			} else {
				leaderStatus = IsNotLeader
			}
		}

		if time.Now().After(lingerDeadline) || leaderStatus == IsNotLeader {
			// if our deadline expired, or we're not the leader, abort loop
			break
		}

		// poll every second if we're the leader until we hit our deadline
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}

	return nil, nil
}

// checks to see if this worker is one with the lowest ID among the running in this workpool. this is used
// to do a sort of best-effort "leader" election, where the leader is the one node that will hang around
// for any future requests for work. In order to be considered, it must be for this workpoolID and with
// a non-expired heartbeat
func isWorkerWithLowestID(ctx context.Context, fsClient *firestore.Client, workerID string, workpoolID string) bool {
	now := time.Now()
	docs, err := fsClient.Collection(workerCollection).
		Where("workpool_id", "==", workpoolID).
		Where("heartbeat_expiry", ">", now).
		Select("__name__").
		Documents(ctx).GetAll()
	if err != nil {
		log.Printf("isWorkerWithLowestID: querying workers: %v", err)
		return false
	}
	for _, doc := range docs {
		if doc.Ref.ID < workerID {
			log.Printf("IsWorkerWithLowestID(workpoolID=%s, workerID=%s) -> false (found worker with lower ID: %s)", workpoolID, workerID, doc.Ref.ID)
			return false
		}
	}
	log.Printf("IsWorkerWithLowestID(workpoolID=%s, workerID=%s) -> true", workpoolID, workerID)
	return true
}

type loopState struct {
	completions  chan taskCompletion
	runningCount int
	curResources *Resources
}

func (ls *loopState) waitForCompletion(ctx context.Context, queue TaskQueue, workerID string) error {
	log.Printf("waitForCompletion...")
	select {
	case c := <-ls.completions:
		log.Printf("%s: Received completion in looper", c.taskID)
		ls.curResources = ls.curResources.Add(c.resources)
		ls.runningCount--
		var exitErr *exec.ExitError
		var err error
		switch {
		case errors.Is(c.err, ErrTaskNotOwned):
			// A write during execution found the task had been taken back
			// (see TaskQueue); there's nothing more to record.
			log.Printf("%s: dropping task: %v", c.taskID, c.err)
			return nil
		case errors.Is(c.err, ErrTaskKilled):
			log.Printf("%s: task killed", c.taskID)
			err = queue.RecordKilled(ctx, c.taskID, workerID)
		case errors.Is(c.err, ErrPriorResultFound):
			log.Printf("%s: task not run, found prior successful result", c.taskID)
			err = queue.RecordPriorResultSuccess(ctx, c.taskID, workerID)
		case errors.As(c.err, &exitErr):
			log.Printf("task %s failed: %v", c.taskID, c.err)
			err = queue.RecordError(ctx, c.taskID, workerID, exitErr.ExitCode())
		case c.err != nil:
			log.Printf("task %s failed: %v", c.taskID, c.err)
			err = queue.RecordFailed(ctx, c.taskID, workerID, c.err.Error())
		default:
			log.Printf("%s: task was successful", c.taskID)
			err = queue.UpdateState(ctx, c.taskID, workerID, StatusWriting, StatusSuccess)
		}
		if errors.Is(err, ErrTaskNotOwned) {
			log.Printf("%s: not recording final state: %v", c.taskID, err)
			return nil
		}
		if err != nil {
			log.Printf("recording final state of task %s: %v", c.taskID, err)
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (ls *loopState) drainCompletions(ctx context.Context, queue TaskQueue, workerID string) error {
	log.Printf("Draining completions...")
	for len(ls.completions) > 0 {
		if err := ls.waitForCompletion(ctx, queue, workerID); err != nil {
			return err
		}
	}
	log.Printf("Completion channel empty")
	return nil
}

func loadJobResources(job *Job) Resources {
	jobResources := NewResources()
	for _, entry := range job.Resources {
		jobResources.Set(entry.Name, entry.Value)
	}
	return jobResources
}

func failAllTasksForJob(ctx context.Context, queue TaskQueue, job *Job, workerID string) error {
	for {
		task, err := queue.ClaimTask(ctx, job.JobID, workerID)
		if err != nil {
			return fmt.Errorf("claiming task to fail for job %s: %w", job.JobID, err)
		}
		if task == nil {
			break
		}
		if err := queue.RecordFailed(ctx, task.TaskID, workerID, "Task requires more resources than allowed by worker pool"); err != nil {
			if errors.Is(err, ErrTaskNotOwned) {
				log.Printf("not failing task %s: %v", task.TaskID, err)
				continue
			}
			return fmt.Errorf("recording task %s as failed: %w", task.TaskID, err)
		}
	}
	return nil
}

func executeTaskBody(ctx context.Context, cfg *WorkerLoopConfig, t *Task) error {
	log.Printf("Executing task %s", t.TaskID)
	taskCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if priorResultSucceeded(taskCtx, cfg.TransferClient, t) {
		return ErrPriorResultFound
	}

	files, err := resolveFilesToLocalize(taskCtx, cfg.TransferClient, t)
	if err != nil {
		return fmt.Errorf("resolving files to localize: %w", err)
	}
	paths, err := prepareWorkDir(taskCtx, cfg.TransferClient, cfg.WorkDirParent, files)
	if err != nil {
		return err
	}

	log.Printf("Prepared input files and the working dir %s", t.TaskID)
	extraDockerArgs := buildDockerArgs(cfg.BindMounts, cfg.UseGPU, t)
	tel, err := OpenTaskEventLog(ctx, paths.logPath, t.TaskID, paths.taskWorkDir, cfg.FSClient)
	if err != nil {
		return fmt.Errorf("opening task event log for %s: %w", t.TaskID, err)
	}
	cfg.Registry.register(t.TaskID, t.JobID, tel, cancel)

	if cfg.StartStreamingAtStart {
		if err := tel.StartStreaming(); err != nil {
			return fmt.Errorf("failed to start streaming %s: %w", t.TaskID, err)
		}
	}

	defer cfg.Registry.unregister(t.TaskID)
	if err := cfg.Queue.UpdateState(ctx, t.TaskID, cfg.WorkerID, StatusClaimed, StatusRunning); err != nil {
		tel.Close()
		return fmt.Errorf("marking task %s running: %w", t.TaskID, err)
	}
	log.Printf("Task %s: Executing (%s) %s", t.TaskID, t.DockerImage, strings.Join(t.Command, " "))
	ru, dockerExecErr := cfg.ExecuteDockerCommand(taskCtx, t.DockerImage, t.Command, EnvList(t.Env), paths.taskWorkDir, extraDockerArgs, tel)
	if dockerExecErr != nil {
		log.Printf("failed to exec: %s", dockerExecErr)
	}
	log.Printf("Task %s: Docker exec completed with err = %s", t.TaskID, dockerExecErr)
	killed := cfg.Registry.wasKilled(t.TaskID)
	if ru != nil {
		if err := cfg.Queue.RecordResourceUsage(ctx, t.TaskID, cfg.WorkerID, ru); err != nil {
			log.Printf("recording resource usage for task %s: %v", t.TaskID, err)
		}
	}
	flushErr := tel.Flush()
	var uploadResultsErr error
	if !killed {
		if err := cfg.Queue.UpdateState(ctx, t.TaskID, cfg.WorkerID, StatusRunning, StatusWriting); err != nil {
			tel.Close()
			return fmt.Errorf("marking task %s writing: %w", t.TaskID, err)
		}
		stats, err := uploadResults(ctx, cfg.TransferClient, paths, t.ResultPath, t.ResultIncludePatterns, t.ResultExcludePatterns)
		uploadResultsErr = err
		// Record the outcome in the log, then upload the log after all other outputs so it
		// includes this summary -- even (especially) when the upload failed.
		summary := stats.summary(err)
		log.Printf("Task %s: %s", t.TaskID, strings.TrimSpace(summary))
		if err := tel.WriteOutput(summary); err != nil {
			log.Printf("Task %s: writing upload summary to log: %v", t.TaskID, err)
		}
		if err := tel.Flush(); err != nil {
			log.Printf("Task %s: flushing log: %v", t.TaskID, err)
		}
		if err := uploadLog(ctx, cfg.TransferClient, paths, t.LogPath); err != nil && uploadResultsErr == nil {
			uploadResultsErr = err
		}
		// task_summary.json goes last so its presence means every other output
		// (including the log) uploaded. Only written when the command actually ran
		// to an exit code.
		if uploadResultsErr == nil {
			if exitCode, ok := taskExitCode(dockerExecErr); ok {
				uploadResultsErr = uploadTaskSummary(ctx, cfg.TransferClient, paths, t.ResultPath, exitCode)
			}
		}
	}
	log.Printf("Task %s: Uploaded results", t.TaskID)
	closeErr := tel.Close()
	cleanupStart := time.Now()
	cleanupErr := cleanupWorkDir(paths)
	log.Printf("Task %s: Cleaned up workdir %s in %s", t.TaskID, paths.workDir, formatDuration(time.Since(cleanupStart)))
	if killed {
		_ = mergeErrors(flushErr, closeErr, cleanupErr)
		return ErrTaskKilled
	}
	finalErr := mergeErrors(dockerExecErr, flushErr, uploadResultsErr, closeErr, cleanupErr)
	log.Printf("Task %s: execution returning err = %s", t.TaskID, finalErr)
	return finalErr
}

func getJobWithPendingTask(ctx context.Context, cfg *WorkerLoopConfig, isLeader func() bool) (*Job, error) {
	pendingTask, err := getPendingTask(ctx, cfg.LingerTime, cfg.WorkpoolID, cfg.Queue, isLeader)
	if err != nil {
		return nil, fmt.Errorf("getting pending task for workpool %s: %w", cfg.WorkpoolID, err)
	}
	if pendingTask == nil {
		return nil, nil
	}
	job, err := cfg.Queue.GetJob(ctx, pendingTask.JobID)
	if err != nil {
		return nil, fmt.Errorf("getting job %s: %w", pendingTask.JobID, err)
	}
	return job, nil
}

func processJob(ctx context.Context, cfg *WorkerLoopConfig, ls *loopState, job *Job) error {
	jobResources := loadJobResources(job)

	for {
		// process any completions which have arrived, which will release resources
		if err := ls.drainCompletions(ctx, cfg.Queue, cfg.WorkerID); err != nil {
			return err
		}

		// figure out if we can run another task or whether we need to wait for an existing task to complete to free resources
		remaining := ls.curResources.Sub(jobResources)
		if !remaining.IsValid() {
			log.Printf("Insufficent resources to start a new task from job %s, waiting for a running task to complete", job.JobID)
			if err := ls.waitForCompletion(ctx, cfg.Queue, cfg.WorkerID); err != nil {
				return err
			}
			continue
		}
		log.Printf("Confirmed that we have sufficent resources to start a new task from job %s", job.JobID)

		task, err := cfg.Queue.ClaimTask(ctx, job.JobID, cfg.WorkerID)
		if err != nil {
			return fmt.Errorf("claiming task: %w", err)
		}
		if task == nil {
			log.Printf("No more tasks for job %s", job.JobID)
			break
		}

		ls.curResources = remaining
		ls.runningCount++
		executeTask(task, jobResources, ls.completions, func(t *Task) error {
			err := executeTaskBody(ctx, cfg, t)
			log.Printf("executeTaskBody(%s) completed", t.TaskID)
			return err
		})
	}

	// make sure all of our tasks in flight are completed before we exit this (and potentially move onto a new job)
	log.Printf("No more tasks for job %s. Waiting for running tasks to complete...", job.JobID)
	for ls.runningCount > 0 {
		if err := ls.waitForCompletion(ctx, cfg.Queue, cfg.WorkerID); err != nil {
			return err
		}
	}

	return nil
}

func workerMainLoop(ctx context.Context, cfg *WorkerLoopConfig) error {
	ls := &loopState{
		completions:  make(chan taskCompletion, 100),
		curResources: cfg.Resources,
	}
	isLeader := func() bool {
		return isWorkerWithLowestID(ctx, cfg.FSClient, cfg.WorkerID, cfg.WorkpoolID)
	}

	log.Printf("Starting workerMainLoop, querying for tasks...")
	for {
		log.Printf("Looking for job with at least one pending task")
		job, err := getJobWithPendingTask(ctx, cfg, isLeader)
		if err != nil {
			return err
		}
		if job == nil {
			break
		}

		if !cfg.Resources.Sub(loadJobResources(job)).IsValid() {
			log.Printf("Job %s requires more resources than this worker can provide; failing all pending tasks", job.JobID)
			if err := failAllTasksForJob(ctx, cfg.Queue, job, cfg.WorkerID); err != nil {
				log.Printf("failAllTasksForJob returned error: %s. Aborting -- this will mean that any tasks in flight will never be marked complete!", err)
				return err
			}
			continue
		}

		if err := processJob(ctx, cfg, ls, job); err != nil {
			log.Printf("processJob returned error: %s. Aborting -- this will mean that any tasks in flight will never be marked complete!", err)
			return err
		}
	}

	log.Printf("Worker main loop complete")
	return nil
}

func (ws *workerState) mainLoop(ctx context.Context, resources *Resources) error {
	execFn := executeDockerCommand
	if ws.noDocker {
		execFn = executeCommandDirect
	}
	queue := NewFirestoreTaskQueue(ws.fsClient, ws.publisher)

	// If the heartbeat finds this worker evicted, cancel everything: stop
	// claiming, and kill in-flight tasks (the monitor has handed them back to
	// pending, so they'll run elsewhere). Their final state writes fail on the
	// cancelled context rather than overwriting whatever the task is now.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-ws.evicted:
			cancel()
		case <-ctx.Done():
		}
	}()

	err := workerMainLoop(ctx, &WorkerLoopConfig{
		WorkpoolID:            ws.workpoolID,
		WorkerID:              ws.workerID,
		Queue:                 queue,
		Resources:             resources,
		TransferClient:        ws.transferClient,
		WorkDirParent:         ws.workDirParent,
		BindMounts:            ws.bindMounts,
		UseGPU:                ws.useGPU,
		Registry:              ws.registry,
		FSClient:              ws.fsClient,
		ExecuteDockerCommand:  execFn,
		LingerTime:            ws.lingerTime,
		StartStreamingAtStart: ws.streamLogs,
	})
	if ws.wasEvicted() {
		return errWorkerEvicted
	}
	return err
}

// executeCommandDirect runs a command directly without Docker.
// The image name and extra docker args are ignored.
// Resource usage is timing-only (no cgroup data available in this mode).
func executeCommandDirect(ctx context.Context, _ string, command []string, env []string, workDir string, _ []string, tel *TaskEventLog) (*ResourceUsage, error) {
	log.Printf("Executing: %s", strings.Join(command, " "))
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Dir = workDir
	cmd.Env = append(os.Environ(), env...)

	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = pw

	pipeErrCh := make(chan error, 1)
	go func() {
		buf := make([]byte, 4096*10)
		for {
			n, err := pr.Read(buf)
			if n > 0 {
				if writeErr := tel.WriteOutput(string(buf[:n])); writeErr != nil {
					pr.CloseWithError(writeErr)
					pipeErrCh <- writeErr
					return
				}
			}
			if err == io.EOF {
				pipeErrCh <- nil
				return
			}
			if err != nil {
				pipeErrCh <- err
				return
			}
		}
	}()

	start := time.Now()
	runErr := cmd.Run()
	end := time.Now()
	pw.Close()
	pipeErr := <-pipeErrCh

	ru := &ResourceUsage{
		StartTime:      start,
		EndTime:        end,
		ElapsedSeconds: end.Sub(start).Seconds(),
	}
	if runErr != nil {
		return ru, fmt.Errorf("could not run command (%s): %w", strings.Join(command, " "), runErr)
	}
	return ru, pipeErr
}

// WorkerRunConfig holds all parameters for running a worker programmatically.
type WorkerRunConfig struct {
	Project    string
	DB         string
	WorkerID   string
	WorkpoolID string
	// Resources is a comma-separated list of name=value pairs (e.g. "slots=1").
	// Defaults to "slots=1" if empty.
	Resources     string
	NoGCP         bool
	NoDocker      bool
	UseGPU        bool
	BindMounts    []string
	WorkDirParent string
	BatchID       string
	LingerTime    time.Duration
	StreamLogs    bool
}

// RunWorker starts a worker and blocks until ctx is cancelled or all pending
// tasks in the workpool are complete. Intended for use by functional tests and
// integration tooling.
func RunWorker(ctx context.Context, cfg WorkerRunConfig) error {
	resources, err := parseResources(cfg.Resources)
	if err != nil {
		return fmt.Errorf("parsing resources: %w", err)
	}

	log.Printf("Starting worker %s in workpool %s", cfg.WorkerID, cfg.WorkpoolID)
	ws, err := startWorker(ctx, cfg.Project, cfg.DB, cfg.WorkerID, cfg.WorkpoolID, cfg.BatchID, cfg.NoGCP, cfg.NoDocker, cfg.StreamLogs, cfg.UseGPU, cfg.BindMounts, cfg.WorkDirParent, cfg.LingerTime)
	if err != nil {
		return fmt.Errorf("starting worker: %w", err)
	}
	defer ws.cleanup()

	mainLoopErr := ws.mainLoop(ctx, resources)
	ws.shutdown()

	if errors.Is(mainLoopErr, errWorkerEvicted) {
		return mainLoopErr
	}
	if mainLoopErr != nil && ctx.Err() == nil {
		return fmt.Errorf("worker main loop: %w", mainLoopErr)
	}
	return nil
}

type TaskPaths struct {
	workDir        string
	taskWorkDir    string
	logPath        string
	localizedFiles []string
}

// uploadResults uploads every file under the work dir that was not localized and
// that passes the include/exclude patterns (see ShouldUploadResult), returning
// statistics about what it scanned, skipped and uploaded. The log is uploaded
// separately (see uploadLog) so that it can include these statistics.
func uploadResults(ctx context.Context, tc TransferClient, paths *TaskPaths, resultPath string, include, exclude []string) (*uploadStats, error) {
	localized := make(map[string]struct{}, len(paths.localizedFiles))
	for _, p := range paths.localizedFiles {
		localized[p] = struct{}{}
	}

	stats := &uploadStats{}
	walkStart := time.Now()
	err := filepath.WalkDir(paths.taskWorkDir, func(localPath string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			stats.dirsScanned++
			return nil
		}
		stats.filesScanned++
		if _, skip := localized[localPath]; skip {
			stats.skippedLocalized++
			return nil
		}
		relPath, err := filepath.Rel(paths.taskWorkDir, localPath)
		if err != nil {
			return err
		}
		if !ShouldUploadResult(filepath.ToSlash(relPath), include, exclude) {
			stats.skippedByPatterns++
			return nil
		}
		// relPath is a raw object-key suffix (a file name may contain '#',
		// '%', spaces, ...), so it is percent-encoded onto resultPath.
		destGCSPath := gcsurl.Join(resultPath, filepath.ToSlash(relPath))
		uploadStart := time.Now()
		uploadErr := tc.uploadFile(ctx, localPath, destGCSPath)
		stats.uploadDuration += time.Since(uploadStart)
		if uploadErr != nil {
			return uploadErr
		}
		stats.filesUploaded++
		if info, err := d.Info(); err == nil {
			stats.bytesUploaded += info.Size()
		}
		return nil
	})
	// The walk includes the uploads, so what remains is scanning.
	stats.scanDuration = time.Since(walkStart) - stats.uploadDuration
	return stats, err
}

// uploadLog uploads the task's log file. It is done after everything else so
// that the log can include the upload summary.
func uploadLog(ctx context.Context, tc TransferClient, paths *TaskPaths, logPath string) error {
	if err := tc.uploadFile(ctx, paths.logPath, logPath); err != nil {
		return fmt.Errorf("uploading log: %w", err)
	}
	return nil
}

// taskExitCode extracts the process exit code from the error returned by the
// docker command. ok is false when the command did not run to an exit code
// (an infrastructure failure), in which case no task_summary.json is written.
func taskExitCode(dockerExecErr error) (code int, ok bool) {
	if dockerExecErr == nil {
		return 0, true
	}
	var exitErr *exec.ExitError
	if errors.As(dockerExecErr, &exitErr) {
		return exitErr.ExitCode(), true
	}
	return 0, false
}

// uploadTaskSummary writes <resultPath>/task_summary.json recording the exit code.
func uploadTaskSummary(ctx context.Context, tc TransferClient, paths *TaskPaths, resultPath string, exitCode int) error {
	data, err := json.MarshalIndent(TaskSummary{ExitCode: exitCode, FinishedAt: time.Now().UTC()}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshalling task summary: %w", err)
	}
	// Stage outside taskWorkDir so it can never be mistaken for a task output.
	localPath := filepath.Join(paths.workDir, TaskSummaryFile)
	if err := os.WriteFile(localPath, data, 0644); err != nil {
		return fmt.Errorf("writing task summary: %w", err)
	}
	defer os.Remove(localPath)
	destPath := gcsurl.Join(resultPath, TaskSummaryFile)
	if err := tc.uploadFile(ctx, localPath, destPath); err != nil {
		return fmt.Errorf("uploading task summary: %w", err)
	}
	return nil
}

// priorResultSucceeded reports whether <t.ResultPath>/task_summary.json exists,
// parses, and records exit_code 0. Any problem reading it means "no": the task
// is simply run normally.
func priorResultSucceeded(ctx context.Context, tc TransferClient, t *Task) bool {
	if t.ResultPath == "" {
		return false
	}
	tmp, err := os.CreateTemp("", "task-summary-*.json")
	if err != nil {
		log.Printf("Task %s: prior result check: %v", t.TaskID, err)
		return false
	}
	tmpPath := tmp.Name()
	tmp.Close()
	defer os.Remove(tmpPath)

	if err := tc.downloadFile(ctx, gcsurl.Join(t.ResultPath, TaskSummaryFile), tmpPath); err != nil {
		return false // normal case: no prior result
	}
	data, err := os.ReadFile(tmpPath)
	if err != nil {
		return false
	}
	var summary TaskSummary
	if err := json.Unmarshal(data, &summary); err != nil {
		log.Printf("Task %s: ignoring unparseable prior %s: %v", t.TaskID, TaskSummaryFile, err)
		return false
	}
	if summary.ExitCode != 0 {
		log.Printf("Task %s: prior result has exit_code %d, re-running", t.TaskID, summary.ExitCode)
		return false
	}
	log.Printf("Task %s: found prior successful result at %s, skipping execution", t.TaskID, t.ResultPath)
	return true
}

func mergeErrors(errs ...error) error {
	var nonNil []error
	for _, err := range errs {
		if err != nil {
			nonNil = append(nonNil, err)
		}
	}
	if len(nonNil) == 0 {
		return nil
	}
	if len(nonNil) == 1 {
		return nonNil[0]
	}

	var b strings.Builder
	fmt.Fprintf(&b, "%d error(s) occurred:\n", len(nonNil))
	for i, err := range nonNil {
		fmt.Fprintf(&b, "%d. %s\n", i+1, err.Error())
	}
	return fmt.Errorf("%s", b.String())
}

func resolveFilesToLocalize(ctx context.Context, tc TransferClient, t *Task) ([]FileToLocalize, error) {
	if t.FilesToLocalizeManifest == "" {
		return t.FilesToLocalize, nil
	}

	tmp, err := os.CreateTemp("", "manifest-*.json")
	if err != nil {
		return nil, fmt.Errorf("creating temp file for manifest: %w", err)
	}
	tmpPath := tmp.Name()
	tmp.Close()
	defer os.Remove(tmpPath)

	if err := tc.downloadFile(ctx, t.FilesToLocalizeManifest, tmpPath); err != nil {
		return nil, fmt.Errorf("downloading files_to_localize manifest %s: %w", t.FilesToLocalizeManifest, err)
	}

	data, err := os.ReadFile(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("reading manifest: %w", err)
	}

	var manifest []FileToLocalize
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("parsing manifest: %w", err)
	}

	// Clone so appending never writes into the task's own backing array.
	return append(slices.Clone(t.FilesToLocalize), manifest...), nil
}

func prepareWorkDir(ctx context.Context, tc TransferClient, workDirParent string, filesToLocalize []FileToLocalize) (*TaskPaths, error) {
	workDir, err := os.MkdirTemp(workDirParent, "task-*")
	if err != nil {
		return nil, fmt.Errorf("creating task dir: %w", err)
	}

	taskWorkDir := filepath.Join(workDir, "work")
	if err := os.Mkdir(taskWorkDir, 0755); err != nil {
		os.RemoveAll(workDir)
		return nil, fmt.Errorf("creating working dir: %w", err)
	}

	logPath := filepath.Join(workDir, "output.log")

	var localizedFiles []string
	for _, f := range filesToLocalize {
		destPath := filepath.Join(taskWorkDir, f.Destination)
		log.Printf("Localizing %s -> %s", f.Source, destPath)
		if err := os.MkdirAll(filepath.Dir(destPath), 0755); err != nil {
			os.RemoveAll(workDir)
			return nil, fmt.Errorf("creating parent dirs for %s: %w", f.Destination, err)
		}
		if err := tc.downloadFile(ctx, f.Source, destPath); err != nil {
			os.RemoveAll(workDir)
			return nil, fmt.Errorf("localizing %s: %w", f.Source, err)
		}
		if f.IsExecutable {
			if err := os.Chmod(destPath, 0755); err != nil {
				os.RemoveAll(workDir)
				return nil, fmt.Errorf("making %s executable: %w", destPath, err)
			}
		}
		localizedFiles = append(localizedFiles, destPath)
	}

	return &TaskPaths{
		workDir:        workDir,
		taskWorkDir:    taskWorkDir,
		logPath:        logPath,
		localizedFiles: localizedFiles,
	}, nil
}

func cleanupWorkDir(paths *TaskPaths) error {
	return os.RemoveAll(paths.workDir)
}

func buildDockerArgs(bindMounts []string, useGPU bool, _ *Task) []string {
	var args []string
	for _, bindMount := range bindMounts {
		args = append(args, "-v", bindMount)
	}
	if useGPU {
		args = append(args, "--gpus", "all")
	}
	return args
}

type workerState struct {
	fsClient       *firestore.Client
	psClient       *pubsub.Client
	gcsClient      *storage.Client // held for Close() only
	transferClient TransferClient
	publisher      *EventPublisher
	workerDoc      *firestore.DocumentRef
	registry       *taskRegistry
	subName        string
	project        string
	workerID       string
	workpoolID     string
	bindMounts     []string
	useGPU         bool
	workDirParent  string
	lingerTime     time.Duration
	streamLogs     bool
	noDocker       bool
	// evicted is closed by the heartbeat when the worker's record is no
	// longer "started"; mainLoop then cancels everything and returns
	// errWorkerEvicted.
	evicted chan struct{}
}

func (ws *workerState) cleanup() {
	ws.publisher.Stop()
	ws.gcsClient.Close()
	ws.psClient.Close()
	ws.fsClient.Close()
}

func startWorker(ctx context.Context, project, db, workerID, workpoolID, batchID string, noGCP, noDocker, streamLogs, useGPU bool, bindMounts []string, workDirParent string, lingerTime time.Duration) (*workerState, error) {
	log.Printf("startWorker 1256")
	var fsClient *firestore.Client
	var err error
	if db != "" {
		fsClient, err = firestore.NewClientWithDatabase(ctx, project, db)
	} else {
		fsClient, err = firestore.NewClient(ctx, project)
	}
	if err != nil {
		return nil, fmt.Errorf("creating firestore client: %w", err)
	}

	psClient, err := pubsub.NewClient(ctx, project)
	if err != nil {
		fsClient.Close()
		return nil, fmt.Errorf("creating pubsub client: %w", err)
	}

	var gcsOpts []option.ClientOption
	if endpoint := os.Getenv("GCS_EMULATOR_ENDPOINT"); endpoint != "" {
		gcsOpts = append(gcsOpts,
			option.WithEndpoint(endpoint),
			option.WithoutAuthentication(),
		)
	}
	gcsClient, err := storage.NewClient(ctx, gcsOpts...)
	if err != nil {
		psClient.Close()
		fsClient.Close()
		return nil, fmt.Errorf("creating storage client: %w", err)
	}

	var instanceName string
	if !noGCP {
		instanceProject, err := metadata.ProjectIDWithContext(ctx)
		if err != nil {
			psClient.Close()
			fsClient.Close()
			gcsClient.Close()
			return nil, fmt.Errorf("reading project ID from metadata server: %w", err)
		}

		zone, err := metadata.ZoneWithContext(ctx)
		if err != nil {
			psClient.Close()
			fsClient.Close()
			gcsClient.Close()
			return nil, fmt.Errorf("reading zone from metadata server: %w", err)
		}

		instance, err := metadata.InstanceNameWithContext(ctx)
		if err != nil {
			psClient.Close()
			fsClient.Close()
			gcsClient.Close()
			return nil, fmt.Errorf("reading instance name from metadata server: %w", err)
		}

		instanceName = fmt.Sprintf("project/%s/zone/%s/instance/%s", instanceProject, zone, instance)
	}

	now := time.Now()
	workerDoc := fsClient.Collection(workerCollection).Doc(workerID)
	_, err = workerDoc.Set(ctx, WorkerRecord{
		WorkerID:        workerID,
		WorkpoolID:      workpoolID,
		BatchID:         batchID,
		InstanceName:    instanceName,
		Status:          "started",
		Expiry:          now.Add(7 * 24 * time.Hour),
		HeartbeatExpiry: now.Add(HeartbeatTTL),
	})
	if err != nil {
		psClient.Close()
		fsClient.Close()
		return nil, fmt.Errorf("registering worker in firestore: %w", err)
	}
	log.Printf("Registered worker %s in Firestore", workerID)

	publisher := NewEventPublisher(psClient.Publisher(workerOutTopic), fsClient)

	if err := publisher.PublishWorkerEvent(ctx, WorkerEvent{
		Type:       "worker_started",
		WorkerID:   workerID,
		WorkpoolID: workpoolID,
	}); err != nil {
		publisher.Stop()
		psClient.Close()
		fsClient.Close()
		return nil, fmt.Errorf("publishing worker_started: %w", err)
	}
	log.Printf("Published worker_started event")

	subName := fmt.Sprintf("%s-%s", workerInTopic, workerID)
	subResourceName := fmt.Sprintf("projects/%s/subscriptions/%s", project, subName)
	topicResourceName := fmt.Sprintf("projects/%s/topics/%s", project, workerInTopic)
	if _, err = psClient.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:  subResourceName,
		Topic: topicResourceName,
	}); err != nil {
		publisher.Stop()
		psClient.Close()
		fsClient.Close()
		return nil, fmt.Errorf("creating subscription %s: %w", subName, err)
	}
	log.Printf("Created subscription %s", subName)

	registry := &taskRegistry{entries: make(map[string]*registeredTask)}

	evicted := make(chan struct{})
	var evictOnce sync.Once
	go runHeartbeat(ctx, fsClient, workerDoc, func() { evictOnce.Do(func() { close(evicted) }) })

	go func() {
		recvErr := psClient.Subscriber(subName).Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
			msg.Ack()
			var m workerControlMessage
			if err := json.Unmarshal(msg.Data, &m); err != nil {
				log.Printf("worker-in: failed to parse message: %v", err)
				return
			}
			switch m.Type {
			case "stream_task_updates":
				if m.TaskID == "" {
					log.Printf("worker-in: stream_task_updates missing task_id")
					return
				}
				tel := registry.getLog(m.TaskID)
				if tel == nil {
					log.Printf("worker-in: no active TaskEventLog for task %s", m.TaskID)
					return
				}
				if err := tel.StartStreaming(); err != nil {
					log.Printf("worker-in: start streaming for task %s: %v", m.TaskID, err)
				}
			case "kill_job":
				if m.JobID == "" {
					log.Printf("worker-in: kill_job missing job_id")
					return
				}
				log.Printf("worker-in: killing tasks for job %s", m.JobID)
				registry.killJob(m.JobID)
			default:
				log.Printf("worker-in: unknown message type %q", m.Type)
			}
		})
		if recvErr != nil && ctx.Err() == nil {
			log.Printf("subscription receive error: %v", recvErr)
		}
	}()

	return &workerState{
		fsClient:       fsClient,
		psClient:       psClient,
		gcsClient:      gcsClient,
		transferClient: &GCSTransferClient{gcsClient: gcsClient},
		publisher:      publisher,
		workerDoc:      workerDoc,
		registry:       registry,
		subName:        subName,
		project:        project,
		workerID:       workerID,
		workpoolID:     workpoolID,
		bindMounts:     bindMounts,
		useGPU:         useGPU,
		workDirParent:  workDirParent,
		lingerTime:     lingerTime,
		streamLogs:     streamLogs,
		noDocker:       noDocker,
		evicted:        evicted,
	}, nil
}

// wasEvicted reports whether the heartbeat found the worker's record no longer
// "started" (see heartbeatOnce).
func (ws *workerState) wasEvicted() bool {
	select {
	case <-ws.evicted:
		return true
	default:
		return false
	}
}

func (ws *workerState) shutdown() {
	// Use a fresh context for shutdown operations since the main context is cancelled.
	ctx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	// An evicted worker's record is already "zombie" and the monitor has
	// already published worker_stopped for it; don't overwrite that with a
	// clean shutdown. Still clean up the subscription below.
	if !ws.wasEvicted() {
		shutdownNow := time.Now()
		_, err := ws.workerDoc.Update(ctx, []firestore.Update{
			{Path: "expiry", Value: shutdownNow},
			{Path: "heartbeat_expiry", Value: shutdownNow},
			{Path: "status", Value: "stopped"},
		})
		if err != nil {
			log.Printf("Failed to update worker record on shutdown: %v", err)
		}

		if err := ws.publisher.PublishWorkerEvent(ctx, WorkerEvent{
			Type:              "worker_stopped",
			WorkerID:          ws.workerID,
			WorkpoolID:        ws.workpoolID,
			CleanlyTerminated: true,
		}); err != nil {
			log.Printf("Failed to publish worker_stopped: %v", err)
		}
	}

	subResourceName := fmt.Sprintf("projects/%s/subscriptions/%s", ws.project, ws.subName)
	if err := ws.psClient.SubscriptionAdminClient.DeleteSubscription(ctx, &pubsubpb.DeleteSubscriptionRequest{
		Subscription: subResourceName,
	}); err != nil {
		log.Printf("Failed to delete subscription %s: %v", ws.subName, err)
	}
}
