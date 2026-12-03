# `job_summary.json`

When a job finishes, the monitor writes a single JSON file to the job's GCS
prefix describing the job, every one of its tasks, and the workpool it ran in.
Firestore is transient (documents expire after 7 days); this file is the
permanent record of the job.

- **Location:** `<job result_path>/job_summary.json`, e.g.
  `gs://my-bucket/prefix/my-job/job_summary.json`. `result_path` is the
  `resultPath` given at submit, or `<gcs_prefix>/<job name>` by default.
  Task outputs sit beside it under `<result_path>/<task index>/`, each with
  its own `task_summary.json` (see [design/datamodel.md](design/datamodel.md)).
- **Writer:** the monitor's job summary poll (`runJobSummaryPoll` in
  `cli/monitor/job_summary_poll.go`), via `JobResultWriter` in
  `cli/job_result_writer.go`. A job with an empty `result_path` gets no file;
  jobs created through the API always have one.
- **Readers:** nothing in sprinkles reads it back yet. Retry deletes it
  (below), and a whole-job short circuit that trusts it is a possible later
  optimisation ([retry-strategy.md](retry-strategy.md)).

## When it is written

The file is written when the monitor computes a **terminal** job state —
`success`, `error`, `failed` or `killed` — from the job's task counts, and it
is written **before** that state is recorded:

1. The poll recomputes the job's state from its tasks.
2. If the new state is terminal, it writes `job_summary.json`.
3. Only if that succeeds does it save the terminal state (and the history
   snapshot, and publish `job_terminated`).

If the write fails, the job is left in its previous, non-terminal state, the
failure is reported in the monitor log (`job summary poll: job <id>: ...`), and
the next poll tries again. So a job the dashboard shows as finished always has
its file in GCS. The converse failure mode to know about: anything that makes
the write fail *persistently* (GCS permissions, or the job's workpool document
no longer existing, since the file includes it) keeps the job from ever
finishing.

The file can be written again, overwriting the old one in place, whenever a
terminal job's summary is recomputed and is still terminal. For example, when a
task stuck active in a pool with no live workers is killed, a job already marked
`success` is recomputed and its file is rewritten with the task as `killed`.

It is deleted when a job is retried (so GCS never says "complete" for a job
that is running again) and rewritten when the retried job finishes. Deleting a
job in the dashboard leaves the file alone.

## Format

A single JSON object, indented with two spaces. The job's own fields are at the
top level, followed by `tasks` and `workpool`:

```json
{
  "job_id": "5b0e3c0e-...",
  "name": "align-samples",
  "workpool_id": "wp-9c51c6df31f68e37d6c2",
  "created_at": "2026-12-02T14:40:12.482Z",
  "expiry": "2026-12-09T14:40:12.482Z",
  "task_count": 2,
  "resources": [{ "name": "slots", "value": 1 }],
  "labels": [{ "name": "project", "value": "depmap" }],
  "result_path": "gs://my-bucket/prefix/align-samples",
  "tasks": [
    {
      "job_id": "5b0e3c0e-...",
      "task_id": "0a1b2c3d-...",
      "task_index": 0,
      "workpool_id": "wp-9c51c6df31f68e37d6c2",
      "status": "success",
      "command": ["python", "align.py", "--sample", "A"],
      "docker_image": "us-docker.pkg.dev/proj/repo/align:1.2",
      "result_path": "gs://my-bucket/prefix/align-samples/0",
      "log_path": "gs://my-bucket/prefix/align-samples/0/log.txt",
      "labels": [],
      "owning_worker_id": "",
      "exit_code": 0,
      "resource_usage": {
        "start_time": "2026-12-02T14:47:01Z",
        "end_time": "2026-12-02T15:12:44Z",
        "elapsed_seconds": 1543.2,
        "exit_code": 0,
        "oom_killed": false,
        "container_memory_peak_bytes": 4294967296
      },
      "last_updated": "2026-12-02T15:12:45Z",
      "expiry": "2026-12-09T14:40:12Z"
    }
  ],
  "workpool": {
    "workpool_id": "wp-9c51c6df31f68e37d6c2",
    "machine_type": "n2-standard-4",
    "region": "us-central1",
    "provision_mode": "spot",
    "max_worker_count": 10
  }
}
```

(Abbreviated: fields that are zero or empty are still present unless noted
below as omitted.)

Timestamps are RFC 3339 / ISO 8601 in UTC. A timestamp that was never set is
`0001-01-01T00:00:00Z`. The file does **not** carry the job's overall status;
derive it from the task statuses (any `killed` → `killed`; else any `failed` →
`failed`; else any `error` → `error`; else `success`).

### Job (top level)

| Field         | Type   | Notes |
|---------------|--------|-------|
| `job_id`      | string | |
| `name`        | string | |
| `workpool_id` | string | |
| `created_at`  | time   | |
| `expiry`      | time   | When the Firestore document expires; the GCS file does not. |
| `task_count`  | number | Number of tasks the job was submitted with. |
| `resources`   | array  | Per-task resource requirements: `[{name, value}]` (e.g. `slots`). |
| `labels`      | array  | `[{name, value}]` |
| `result_path` | string | The prefix this file was written under. Omitted if empty. |
| `tasks`       | array  | Every task of the job (see below), in no particular order; sort by `task_index`. |
| `workpool`    | object or `null` | The job's workpool configuration (see below). `null` if the job has no `workpool_id`. |

### Task

| Field                       | Type   | Notes |
|-----------------------------|--------|-------|
| `job_id`, `task_id`         | string | |
| `task_index`                | number | Position within the job, from 0. |
| `workpool_id`               | string | |
| `status`                    | string | `success`, `error` (command exited non-zero), `failed` (infrastructure failure; it never ran to completion), or `killed`. A finished job has no `pending`, `claimed`, `running` or `writing` tasks. |
| `command`                   | array of string | |
| `docker_image`              | string | |
| `result_path`               | string | Where the task's outputs, `task_summary.json` and log were uploaded. |
| `log_path`                  | string | |
| `files_to_localize_manifest`| string | Omitted if empty. |
| `files_to_localize`         | array  | `[{source, destination, is_executable}]`. Omitted if empty. |
| `env`                       | array  | `[{name, value}]` set in the task's container. Omitted if empty. **Values are written as submitted**, so don't pass secrets this way if the bucket is widely readable. |
| `labels`                    | array  | `[{name, value}]` |
| `owning_worker_id`          | string | Empty for a finished task. |
| `failure_reason`            | string | Why a `failed` or `killed` task ended, when known. Omitted if empty. |
| `exit_code`                 | number | |
| `resource_usage`            | object | Omitted if the task never ran. See below. |
| `found_prior_result`        | bool   | `true` if the worker found an earlier run's `task_summary.json` with exit code 0 and adopted it instead of running the task. Omitted when false. |
| `last_updated`, `expiry`    | time   | |

### `resource_usage`

Always present when the object is: `start_time`, `end_time`, `elapsed_seconds`,
`exit_code`, `oom_killed`. The `container_*` fields come from the container's
cgroup and are omitted when unavailable (for example with `--no-docker`):
memory (`container_memory_peak_bytes`, `container_memory_limit_bytes`,
`container_memory_oom_kill_count`, `container_memory_major_faults`,
`container_memory_workingset_refaults`), CPU (`container_cpu_usage_usec`,
`container_cpu_user_usec`, `container_cpu_system_usec`,
`container_cpu_throttled_usec`, `container_cpu_throttled_periods`), pressure
stall totals in microseconds (`container_cpu_stall_{some,full}_usec`,
`container_memory_stall_{some,full}_usec`,
`container_io_stall_{some,full}_usec`), I/O (`container_io_read_bytes`,
`container_io_write_bytes`, `container_io_read_ops`,
`container_io_write_ops`) and `container_pids_peak`. The authoritative
definition is `ResourceUsage` in `cli/task_queue.go`.

### `workpool`

The workpool's configuration as stored in the `WorkPools` collection: identity
and hardware (`workpool_id`, `project_id`, `machine_type`, `boot_disk_size_gb`,
`boot_disk_type`, `accelerators`, `provision_mode`, `region`, `zones`,
`service_account`), worker setup (`root_dir`, `sprinkles_worker_gcs_path`,
`resources`, `empty_volumes`, `gcs_mounts`, `labels`, `linger_time_sec`),
provisioning limits (`max_worker_count`, `max_preemptible_worker_attempts`,
`max_workers_per_request`, `vm_shutdown_grace_period_sec`,
`max_zombies_before_abort`, `max_consecutive_failed_batches`), the
`workpool_spec_hash` it was created from, and `expiry`. `empty_volumes` and
`gcs_mounts` use camelCase keys (`mountPoint`, `sizeInGB`, `mountPath`,
`gcsPath`, `mountOptions`). The `state`, `state_message`, `last_incident_at`
and `incident_count` fields are present but empty: workpool state lives in
the workpool summary, not in this document. The authoritative definition is
`WorkPool` in `cli/task_queue.go`.

## Compatibility

The structure is produced directly by serializing the Go types `Job`, `Task`,
`WorkPool` and `ResourceUsage` (`JobSummaryOutput` in `cli/task_queue.go`), so
adding a field to one of them adds it to the file. Consumers should ignore
unknown fields. There is no version field.
