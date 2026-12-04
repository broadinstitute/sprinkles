# Sprinkles Dashboard API

This document specifies the REST API for the Sprinkles v100 dashboard backend. It is adapted from the original `dashboard-backend` implementation, with names and structure updated to match the v100 data model described in `docs/design/datamodel.md`.

---

## Overview

- **Base URL prefix**: `/api/v1`. With `--prefix <path>` (on `sprinkles dev dashboard-backend` and `sprinkles dev serve`), every route, API and UI alike, moves under that path, e.g. `/sprinkles/api/v1/...`, for running behind a reverse proxy.
- **Default port**: `8080` (`--addr`, default `:8080`)
- **Routing**: routes are registered in `NewDashboardHandler` (`cli/dev/dashboard_backend.go`). An unmatched path under `/api/` gets a JSON `404 NOT_FOUND`. Every other path serves the embedded dashboard UI, with a fallback to `index.html` for client-side routes.
- **CORS**: All origins permitted for `GET`, `POST`, `PATCH`, `DELETE` and `OPTIONS` (headers `Content-Type`, `Authorization`). Every `OPTIONS` preflight is answered with `204` before authentication.
- **Auth**: Every request under `/api/v1/*` requires `Authorization: Bearer <api-key>`, validated by `apiKeyAuthMiddleware` against the `APIKeys` Firestore collection (see [`APIKeys`](datamodel.md#apikeys) in `datamodel.md`), with a 10-minute in-memory cache so Firestore isn't hit on every request. A missing or invalid key gets `403 FORBIDDEN`. Keys are issued out-of-band via the `sprinkles add-api-key` CLI command, not through this API. The authenticated user is recorded and auto-attached as a `user=<name>` label on jobs submitted via `POST /api/v1/job`.

  This is unrelated to the separate GCP-service-account mechanism used only by `POST /api/v1/subscriptions`, which impersonates a configured service account to mint a short-lived token scoped to Pub/Sub for client-side event streaming.

### Error response format

All error responses use the same envelope:

```json
{
  "error": "human-readable message",
  "code": "NOT_FOUND | BAD_REQUEST | CONFLICT | INTERNAL_ERROR | FORBIDDEN"
}
```

HTTP status codes:
| Code | Meaning |
|------|---------|
| 200 | Success with body |
| 204 | Success, no body |
| 400 | Invalid request body or query parameter |
| 403 | Missing or invalid API key |
| 404 | Entity not found |
| 409 | Conflict (a job submission matches an existing job's result path but not its tasks) |
| 500 | Backend or GCP API failure |

---

## Workpools

Workpools correspond to the `WorkPools` Firestore collection. They replace the old "cluster" concept.

### `GET /api/v1/workpools`

List all workpools.

**Response** `200 OK` — array of WorkpoolSummary:

```json
[
  {
    "workpool_id": "string",
    "machine_type": "string",
    "region": "string",
    "state": "string (idle | ok | unhealthy | halted)",
    "state_message": "string",
    "last_incident_at": "RFC3339 timestamp | null",
    "incident_count": "integer",
    "labels": [{ "name": "string", "value": "string" }],
    "expiry": "RFC3339 timestamp"
  }
]
```

**Firestore**: full scan of `WorkPools` (config) joined in-memory with a full scan of `WorkPoolSummary` (mutable state — `state`/`state_message`/`last_incident_at`/`incident_count`), keyed by `workpool_id`. A workpool with no `WorkPoolSummary` doc yet gets zero-valued state fields rather than being omitted.

---

### `GET /api/v1/workpool/{workpool_id}`

Get a single workpool's configuration and current status.

**Path parameters**:

- `workpool_id` — required

**Response** `200 OK`:

```json
{
  "workpool_id": "string",
  "project_id": "string",
  "service_account": "string",
  "machine_type": "string",
  "region": "string",
  "zones": ["string"],
  "root_dir": "string",
  "sprinkles_worker_gcs_path": "string",
  "resources": [{ "name": "string", "value": "float64" }],
  "empty_volumes": [
    { "mountPoint": "string", "type": "string", "sizeInGB": "integer" }
  ],
  "gcs_mounts": [
    {
      "mountPath": "string",
      "gcsPath": "string",
      "mountOptions": ["string"]
    }
  ],
  "accelerators": [{ "type": "string", "count": "integer" }],
  "provision_mode": "string: spot|normal|flex",
  "labels": [{ "name": "string", "value": "string" }],
  "max_worker_count": "integer",
  "max_preemptible_worker_attempts": "integer",
  "max_workers_per_request": "integer",
  "max_zombies_before_abort": "integer",
  "max_consecutive_failed_batches": "integer",
  "state": "string (idle | ok | unhealthy | halted)",
  "state_message": "string",
  "last_incident_at": "RFC3339 timestamp | null",
  "incident_count": "integer",
  "expiry": "RFC3339 timestamp"
}
```

The entries of `empty_volumes` and `gcs_mounts` use camelCase keys, unlike the rest of this response, because they serialize the shared `EmptyVolume`/`GCSMount` structs whose JSON tags match the submit request. `project_id` is the project the workpool's Batch jobs run in, which `POST /api/v1/job` sets to the backend's own project when the submission omits it. Workpools created before that default existed have an empty `project_id`, which also means the backend's project.

**Errors**: `404` if not found.

**Firestore**: `WorkPools/{workpool_id}` — key lookup, plus a second best-effort key lookup on `WorkPoolSummary/{workpool_id}` for the mutable `state`/`state_message`/`last_incident_at`/`incident_count` fields. If the summary doc doesn't exist (or fails to parse), those fields are silently left zero-valued rather than the request failing.

`max_preemptible_worker_attempts` is enforced by the monitor as a **rolling 1-hour budget** of `zombie`-type `workpool_incident` events (its proxy for preemption) for the workpool, not a lifetime total — see the `Events`/`workpool_incident` discussion in `datamodel.md`.

---

### `PATCH /api/v1/workpool/{workpool_id}`

Update one or more of a workpool's provisioning/watchdog parameters on an existing workpool, without resubmitting a job (which would mint a new workpool ID, since these fields are part of `computeWorkpoolSpecHash`). Every field in the request body is optional; only fields present in the JSON are changed — an omitted field is left untouched. An empty body is accepted as a no-op.

Because the monitor reads `WorkPools` fresh from Firestore on every provisioning/watchdog poll (no in-memory cache, unlike `SprinklesConfig`), a change here takes effect on the monitor's very next poll — no dashboard-backend or monitor restart required.

**Path parameters**:

- `workpool_id` — required

**Request body** (all fields optional):

```json
{
  "max_worker_count": "integer",
  "max_preemptible_worker_attempts": "integer",
  "max_workers_per_request": "integer",
  "max_zombies_before_abort": "integer",
  "max_consecutive_failed_batches": "integer"
}
```

A negative value for any field is rejected with `400`. Note `0` is meaningful and means different things per field:

- `max_worker_count` / `max_preemptible_worker_attempts`: `0` is read literally by the monitor — `0` pauses provisioning entirely / disables preemptible VMs entirely for this workpool.
- `max_workers_per_request` / `max_zombies_before_abort` / `max_consecutive_failed_batches`: `0` falls back to the monitor's built-in default for that parameter (see `monitor.param`), rather than being used literally.

**Response** `200 OK` — the resulting values for all 5 fields after the update:

```json
{
  "workpool_id": "string",
  "max_worker_count": "integer",
  "max_preemptible_worker_attempts": "integer",
  "max_workers_per_request": "integer",
  "max_zombies_before_abort": "integer",
  "max_consecutive_failed_batches": "integer"
}
```

**Errors**: `400 BAD_REQUEST` for malformed JSON, an unknown field, or a negative value. `404 NOT_FOUND` if the workpool doesn't exist.

**Firestore**: one transaction on `WorkPools/{workpool_id}` — reads the doc (404 if missing), then updates only the fields present in the request body.

Note: `WorkPoolSummary`'s own copy of `max_preemptible_worker_attempts` is a snapshot taken once at first write and intentionally never updated thereafter (see `WorkPoolSummary` in `datamodel.md`) — this endpoint does not touch it, since provisioning always reads the live value from `WorkPools` directly.

---

### `POST /api/v1/workpool/{workpool_id}/reset`

Clear a `halted` workpool back to `ok` so provisioning resumes (`monitor.ResetHaltedWorkPool`). The reset time is recorded as `halt_reset_at` on the workpool's state, so batch failures from before the reset don't count toward the next halt decision. If the workpool isn't halted, nothing changes.

**Path parameters**: `workpool_id` — required. **Request body**: none.

**Response** `200 OK`:

```json
{
  "workpool_id": "string",
  "previous_state": "string (idle | ok | unhealthy | halted)",
  "new_state": "string (ok if previous_state was halted, otherwise equal to previous_state)"
}
```

**Errors**: `404 NOT_FOUND` if the workpool doesn't exist. `500 INTERNAL_ERROR` on a Firestore failure.

**Firestore**: reads the workpool through `monitor.FirestoreWorkPoolStore`, and when it is halted saves its state (`state = ok`, `halt_reset_at = now`) to `WorkPoolSummary/{workpool_id}`.

---

### `POST /api/v1/workpool/{workpool_id}/terminate`

Shut a workpool down completely. In order:

1. **Halt** the workpool (unless it is already halted), so the monitor stops provisioning replacement batches while the remaining steps run. If this write fails, the request fails with `500` and nothing else is done. The workpool goes back to `idle` once everything has drained, and a manual `reset` also clears the halt.
2. **Kill every job** that still has a `pending`, `claimed`, `running` or `writing` task in the workpool, using the same mechanism as [`POST /api/v1/job/{job_id}/cancel`](#post-apiv1jobjob_idcancel) (`KillJobWithClients`).
3. **Terminate every `pending`/`started` batch** in the workpool: calls the Batch API to terminate the GCP Batch job (skipped for a batch that has no `job_id` yet), then marks the `BatchAPIRequests` doc `status = terminated`, `termination_reason = "Workpool terminated by operator"`.

A failure on one job or batch doesn't stop the rest. It is reported in `errors` and the response is still `200`.

**Path parameters**: `workpool_id` — required. **Request body**: none.

**Response** `200 OK`:

```json
{
  "workpool_id": "string",
  "killed_jobs": "integer",
  "terminated_batches": "integer",
  "errors": ["string (omitted when empty)"]
}
```

**Errors**: `404 NOT_FOUND` if the workpool doesn't exist. `500 INTERNAL_ERROR` if the workpool can't be read, the Batch API client can't be created, or the halt can't be saved.

**Firestore**: `WorkPoolSummary/{workpool_id}` (state); `Tasks` query `workpool_id == {id} && status in (pending, claimed, running, writing)` projected to `job_id`; the cancel writes for each job; `BatchAPIRequests` query `workpool_id == {id} && status in (pending, started)` and one save per batch.

**Pub/Sub**: one `kill_job` message to `sprinkles-worker-in` per killed job.

---

### `GET /api/v1/workpool/{workpool_id}/batches`

List all GCP Batch submissions associated with this workpool.

**Path parameters**:

- `workpool_id` — required

**Response** `200 OK` — array of BatchRequest:

```json
[
  {
    "batch_id": "string",
    "job_id": "string (GCP Batch job resource name)",
    "project_id": "string",
    "workpool_id": "string",
    "expected_vm_count": "integer",
    "preemptible": "boolean",
    "submitted_at": "RFC3339 timestamp",
    "running_since": "RFC3339 timestamp | null",
    "registered_worker_count": "integer",
    "status": "string (pending | started | completed | failed | terminated)",
    "unhealthy": "boolean",
    "termination_reason": "string, omitted if empty",
    "labels": [{ "name": "string", "value": "string" }]
  }
]
```

**Firestore**: `BatchAPIRequests` — query `workpool_id == {workpool_id}` filtered to `status in [pending, started, completed, failed, terminated]` (`deleted` batches are excluded), ordered by `submitted_at` descending.

> **Note**: The old API exposed a `log-summary` endpoint that fetched GCP Cloud Logging entries filtered by a `sprinkles-cluster` label on the Batch job. The v100 data model does not attach that label. Re-enabling log aggregation requires labelling batch jobs with `workpool_id` at creation time and updating this endpoint to query Cloud Logging accordingly.

---

### `GET /api/v1/batch/{batch_id}`

Get a single batch request by its internal ID.

**Path parameters**:

- `batch_id` — required

**Response** `200 OK` — same shape as one element of `/workpool/{workpool_id}/batches` above.

**Errors**: `404` if not found.

**Firestore**: `BatchAPIRequests/{batch_id}` — key lookup.

---

### `GET /api/v1/workpool/{workpool_id}/summary`

Get the current mutable counters for a workpool — the same data joined into `GET /api/v1/workpool/{workpool_id}` above, but as its own resource and including the full breakdown of per-state counts.

**Path parameters**:

- `workpool_id` — required

**Response** `200 OK`:

```json
{
  "workpool_id": "string",
  "last_updated": "RFC3339 timestamp",
  "expected_preemptible_workers": "integer",
  "expected_nonpreemptible_workers": "integer",
  "unhealthy_batch_count": "integer",
  "batch_api_request_counts": [{ "state": "string", "count": "integer" }],
  "preemptible_workers": [{ "state": "string", "count": "integer" }],
  "nonpreemptible_workers": [{ "state": "string", "count": "integer" }],
  "tasks": [{ "state": "string", "count": "integer" }]
}
```

Each of the four count arrays is `null` rather than `[]` when there are no entries. The same applies to each entry of `summary-history` below.

**Errors**: `404` if no `WorkPoolSummary` document exists yet for this workpool.

**Firestore**: `WorkPoolSummary/{workpool_id}` — key lookup.

---

### `GET /api/v1/workpool/{workpool_id}/summary-history`

Get the time-series of `WorkPoolSummary` snapshots for a workpool, for plotting workpool health/capacity over time.

**Path parameters**:

- `workpool_id` — required

**Response** `200 OK` — array ordered by `timestamp` ascending:

```json
[
  {
    "workpool_id": "string",
    "timestamp": "RFC3339 timestamp",
    "expected_preemptible_workers": "integer",
    "expected_nonpreemptible_workers": "integer",
    "unhealthy_batch_count": "integer",
    "batch_api_request_counts": [{ "state": "string", "count": "integer" }],
    "preemptible_workers": [{ "state": "string", "count": "integer" }],
    "nonpreemptible_workers": [{ "state": "string", "count": "integer" }],
    "tasks": [{ "state": "string", "count": "integer" }]
  }
]
```

An empty history (no snapshots yet) is a `200` with an empty array, not a `404`.

**Firestore**: `WorkPoolSummaryHistory` — query `workpool_id == {workpool_id}`, ordered by `timestamp` ascending.

---

## Jobs

Jobs correspond to the `Jobs` Firestore collection.

### `POST /api/v1/job`

Submit a new job. Creates the `WorkPool` (if it doesn't already exist), the `Jobs` document, one `Tasks` document per task, and the initial `JobSummary`, then publishes a `job_created` event.

**Request body**:

```json
{
  "name": "string (required)",
  "resources": [{ "name": "string", "value": "float64" }],
  "filesToLocalize": [
    /* FileToLocalize, prepended to every task's own filesToLocalize */
  ],
  "filesToLocalizeManifest": "string (optional gs:// path; see below)",
  "labels": [{ "name": "string", "value": "string" }],
  "resultPath": "string (optional gs:// prefix; see below)",
  "tasks": [
    {
      "filesToLocalize": [
        /* FileToLocalize */
      ],
      "filesToLocalizeManifest": "string (optional gs:// path; see below)",
      "image": "string (required)",
      "command": ["string", "... (required, non-empty)"],
      "destination": "string (optional; overrides this task's result_path)",
      "env": [{ "name": "string", "value": "string" }]
    }
  ],
  "workpool": {
    "id": "string (optional; see below)",
    "projectID": "string (default: the backend's own project; must match ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ if set)",
    "machineType": "string (required)",
    "bootDiskSizeGb": "integer (default: 50)",
    "bootDiskType": "string (default: pd-balanced)",
    "rootDir": "string (default: /mnt/sprinkles)",
    "sprinklesWorkerGCSPath": "string (default: SprinklesConfig.sprinkles_worker_gcs_path)",
    "resources": [{ "name": "string", "value": "float64" }],
    "emptyVolumes": [
      { "mountPoint": "string", "type": "string", "sizeInGB": "integer" }
    ],
    "gcsMounts": [
      {
        "mountPath": "string",
        "gcsPath": "string (gs:// URL)",
        "mountOptions": ["string"]
      }
    ],
    "region": "string (default: SprinklesConfig.region)",
    "zones": ["string"],
    "serviceAccount": "string (default: SprinklesConfig.service_account, or sprinkles-worker@{projectID}.iam.gserviceaccount.com when projectID is another project)",
    "labels": [{ "name": "string", "value": "string" }],
    "accelerators": [{ "type": "string", "count": "integer" }],
    "provisionMode": "string: spot|normal|flex (default: spot)",
    "maxWorkerCount": "integer (default: 1)",
    "maxPreemptibleWorkerAttempts": "integer (default: 1)",
    "maxWorkersPerRequest": "integer (default: 25)",
    "vmShutdownGracePeriodSec": "integer (default: 600)",
    "maxZombiesBeforeAbort": "integer (default: 3)",
    "maxConsecutiveFailedBatches": "integer (default: 3)",
    "lingerTimeSec": "integer (default: 600)"
  }
}
```

The decoder rejects unknown fields (`400`), at any nesting level. A `FileToLocalize` is `{"source": "string (gs:// URL)", "destination": "string", "is_executable": "boolean"}`; note the snake_case `is_executable`. Every `gs://` URL in the request has a percent-encoded object key (a literal `#` is `%23`, `%` is `%25`). `source` and `filesToLocalizeManifest` may pin an object generation as `gs://bucket/key#<generation>`. See [`gs://` URLs](datamodel.md#gs-urls) in `datamodel.md`. Every URL is checked at submission: a malformed one (a stray `%`, a non-numeric `#` suffix, a non-`gs://` `source`) or a generation on `resultPath`/`destination` is a `400`. The default `result_path` percent-encodes the job name: a job named `my job` lands at `{gcs_prefix}/my%20job`.

Both the workpool's `resources` and the job's `resources` get a `{"name": "slots", "value": 1}` entry added if they don't already list `slots`. Defaults are applied to the workpool spec before its ID and `workpool_spec_hash` are computed. A field set to `0` or `""` counts as omitted and gets the default, so `maxWorkerCount: 0` can't be submitted (use `PATCH /workpool/{id}` afterwards to pause a pool).

**Large file lists: `filesToLocalizeManifest`.** `filesToLocalize` is stored inline on every task document, and the job-level list is copied onto every task. Firestore limits a document to 1 MiB, so a task that localizes thousands of files (a gather step, say) can exceed it. Use a manifest for those: upload a JSON array of `FileToLocalize` to GCS and pass its `gs://` path as `filesToLocalizeManifest`, either per task or once at the top level. A top-level manifest is stored on every task that doesn't set its own. It is the equivalent of a large job-level `filesToLocalize` without the per-task copies. Before running a task, the worker downloads the manifest and localizes its entries in addition to the task's inline `filesToLocalize` (`resolveFilesToLocalize` in `cli/worker.go`). Rules:

- The path must be a valid `gs://` object URL (`400` otherwise). That's the only scheme the worker's transfer client reads. Like any source, it may pin a generation (`…/manifest.json#<generation>`).
- A task holds a single manifest path, so setting `filesToLocalizeManifest` on both the job and a task is a `400`. Put the job-wide entries into each task's manifest instead.
- The manifest isn't read or checked at submission. A missing or malformed manifest fails the task when a worker picks it up. The object must still exist when the task runs, including when it is retried later.
- `sprinkles submit` stages local `source` paths found in `filesToLocalize`, but doesn't look inside a manifest. Every `source` in a manifest must already be a `gs://` URL.
- A retry compares only task count and commands, so a resubmission with a different manifest still retries the existing job, and its tasks keep the old manifest path.

**Task environment: `env`.** Each task may list environment variables as `{"name", "value"}` pairs, stored on the task document as `env`. Names must match `^[A-Za-z_][A-Za-z0-9_]*$` and be unique within a task, and a value can't contain a NUL byte (`400` otherwise). The worker passes them to `docker run` as `-e NAME` with the value supplied through docker's own environment, so values don't appear in the worker's logged command line. A task variable overrides one of the same name set by the image. With `--no-docker` they are added to the command's environment, overriding the worker's. Values are stored in Firestore in plain text and are readable by anyone who can read the task, so don't put secrets in them. As with manifests, a retry doesn't compare `env`: the retried tasks keep their original values.

`accelerators` lists GPU accelerator types to attach to each worker VM, e.g. `[{"type": "nvidia-tesla-t4", "count": 1}]`. Machine types in the A2/A3/A4/G2/G4 families have GPUs pre-attached and need no explicit `accelerators` entry; N1 machine types need one. Omitting `accelerators` (or passing an empty list) requests no GPU. Whichever way GPU use is determined, the workpool's boot disk image is always Batch's `batch-debian` image (not `batch-cos`) and `install_gpu_drivers` is set on the Batch job whenever a GPU is in use — see `machineTypeHasGPU`/`CreateJob` in `cli/monitor/batch_api.go`.

`provisionMode` selects the worker VMs' provisioning strategy:

| Value            | Batch API provisioning model                       | Notes                                                                                                                                                                |
| ---------------- | -------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `spot` (default) | `SPOT`, falling back to `STANDARD`                 | The monitor's existing rolling budget (`maxPreemptibleWorkerAttempts` over the last hour of zombie incidents) decides the spot/standard split per provisioning poll. |
| `normal`         | `STANDARD`                                         | Always on-demand; no spot/standard split.                                                                                                                            |
| `flex`           | `FLEX_START` (with `reservation = NO_RESERVATION`) | DWS Flex Start queuing, useful for GPU-heavy machine types (A2/A3/A4) with limited on-demand capacity.                                                               |

If `workpool.id` is omitted, it's derived deterministically as `"wp-" + sha256(canonical JSON of the resolved workpool spec)[:20]` — submitting the same workpool spec twice (without an explicit `id`) reuses the same workpool. Either way the resolved ID must match `^[a-z][a-z0-9-]{0,34}$` or the request is rejected. `workpool_spec_hash` (see `datamodel.md`) is computed and stored on the `WorkPools` document at this point too.

The authenticated caller's user (from the API-key auth middleware) is auto-appended as a `user=<name>` label — not something the client sends explicitly.

An optional top-level `"resultPath"` (a `gs://` prefix, trailing `/` stripped) sets the job's `result_path`; if omitted it defaults to `{SprinklesConfig.gcs_prefix}/{name}`. Task `result_path`/`log_path` are derived as `{job result_path}/{task_index}` and `.../{task_index}/stdout.txt`; a task's explicit `destination` overrides its `result_path`.

**Retry of an existing job.** A job's identity is its `result_path`. If a live (unexpired) job already has the same `result_path`, this request is a **retry** of that job rather than a new submission:

- The existing job must have the same number of tasks (its `task_count`), and each task's `command` must equal the existing task at the same index; otherwise the request fails with `409 CONFLICT`. Nothing else in the request is compared or applied (workpool, resources, labels, image and files are ignored on a retry), except as below.
- If the existing job is missing some of its tasks (because the submission that created it failed part way through writing them), the missing ones are written from this request, the same way a new submission writes them, and `job_created` is published.
- No `WorkPools`, `Jobs` or `JobSummary` document is created. Instead the existing job is retried exactly as by [`POST /api/v1/job/{job_id}/retry`](#post-apiv1jobjob_idretry), and its ID is returned.
- If several live jobs share a `result_path` (concurrent submissions race and are not serialized), the most recently created one is used.

If no live job matches, a new job is created. Its tasks may still be skipped by workers: before running, a worker looks for `{task result_path}/task_summary.json` and, if it exists with `exit_code` 0, marks the task `success` with `found_prior_result=true` without running it (see `datamodel.md`).

**Response** `200 OK`:

```json
{
  "id": "string (the new job_id, or the existing job_id on a retry)",
  "retried": "boolean (omitted unless true)",
  "resetTasks": "integer (retry only: number of tasks put back to pending; omitted when 0)",
  "warning": "string (retry only, optional; e.g. the workpool is halted)"
}
```

**Errors**: `400 BAD_REQUEST` for any validation failure (missing `name`/`machineType`/`image`/`command`, malformed `projectID`, empty `tasks`, `provisionMode` not one of `spot`/`normal`/`flex`, a malformed `gs://` URL in `filesToLocalize[].source`, `filesToLocalizeManifest`, `resultPath` or `destination` (see [`gs://` URLs](datamodel.md#gs-urls)), a manifest set on both the job and a task, unknown JSON fields, invalid resolved workpool ID). `409 CONFLICT` if the submission matches an existing job's `result_path` but not its task count or commands. `500 INTERNAL_ERROR` for a Firestore write failure at any of the writes described below. If the job was created but writing its tasks failed, the message says so; submitting the same request again writes the missing tasks (see above). A failure to publish the `job_created` event is logged but does **not** fail the request — the monitor's periodic poll picks up the job regardless.

**Firestore**: `Jobs` query `result_path == {result_path}` (plus a `JobSummary` lookup per live candidate to skip deleted jobs) to detect a retry; then `Set` on `WorkPools/{workpool_id}`; then, in one transaction, `Set` on `Jobs/{job_id}` and `JobSummary/{job_id}` (with `task_count`); then one `Create` per task on `Tasks/{task_id}` through a `BulkWriter` (not a transaction: a large job exceeds Firestore's commit size limit), where a task that already exists is left alone. Task IDs are deterministic (see `Tasks` in `datamodel.md`). These writes are not cancelled if the client disconnects. While tasks are being written the monitor counts the missing ones as pending (see `JobSummary` in `datamodel.md`).

**Pub/Sub**: publishes `job_created` to `sprinkles-events`.

---

### `GET /api/v1/jobs`

List job summaries with optional time range filtering. Summaries are read from the `JobSummary` collection (not `Jobs`) because the summarised task counts live there.

**Query parameters**:

- `after` — optional RFC3339 timestamp; return only jobs where `created_at > after`
- `before` — optional RFC3339 timestamp; return only jobs where `created_at <= before`
- `workpool_id` — optional; filter to a specific workpool

**Response** `200 OK` — array of JobSummaryResponse, newest `created_at` first:

```json
[
  {
    "job_id": "string",
    "workpool_id": "string",
    "name": "string",
    "created_at": "RFC3339 timestamp",
    "state": "string (pending | in_progress | in_progress_with_error | in_progress_with_failure | success | error | failed | killed | deleted)",
    "tasks": [{ "state": "string", "count": "integer" }],
    "labels": [{ "name": "string", "value": "string" }],
    "expiry": "RFC3339 timestamp",
    "last_updated": "RFC3339 timestamp"
  }
]
```

**Errors**: `400 BAD_REQUEST` for a malformed `after`/`before` timestamp.

Deleted jobs (`state` = `deleted`) are returned like any other; it is up to the client to hide them (the dashboard does, unless "Show deleted jobs" is checked).

**Firestore**: `JobSummary` — filter by `workpool_id` if provided; filter by `created_at` range when `after`/`before` are supplied. When `workpool_id` is provided, the server-side `ORDER BY created_at` is skipped (to avoid requiring a composite index) and results are instead sorted client-side, on the assumption that a single workpool's job list is small.

---

### `GET /api/v1/job/{job_id}`

Get a single job's definition.

**Path parameters**:

- `job_id` — required

**Response** `200 OK`:

```json
{
  "job_id": "string",
  "name": "string",
  "workpool_id": "string",
  "created_at": "RFC3339 timestamp",
  "task_count": "integer",
  "resources": [{ "name": "string", "value": "float64" }],
  "labels": [{ "name": "string", "value": "string" }]
}
```

**Errors**: `404` if not found.

**Firestore**: `Jobs/{job_id}` — key lookup.

---

### `POST /api/v1/job/{job_id}/labels`

Add, overwrite, or remove labels on an existing job. See the label-mutation note under `Jobs` in `datamodel.md` — this is the one exception to `Jobs`/`JobSummary` otherwise being write-once-then-monitor-owned.

**Path parameters**:

- `job_id` — required

**Request body**:

```json
{
  "set": [{ "name": "string (required, non-empty)", "value": "string" }],
  "remove": ["string (label name)"]
}
```

Semantics: starting from the job's existing labels, any label whose name is in `remove` **or** in `set` is dropped, then every label in `set` is appended — so `set` always overwrites an existing label of the same name rather than duplicating it. The decoder rejects unknown fields (`400`).

**Response** `200 OK` — the resulting label set after the operation:

```json
{ "labels": [{ "name": "string", "value": "string" }] }
```

**Errors**: `400 BAD_REQUEST` for malformed JSON or a `set` entry with an empty `name`. `404 NOT_FOUND` if the job doesn't exist.

**Firestore**: one transaction that updates the `labels` field on `Jobs/{job_id}`, and — best-effort, only if the document exists — the `labels` field on `JobSummary/{job_id}`. If the `JobSummary` doc is missing, the job's labels are still updated and the summary is simply left out of sync. Not mirrored into `JobSummaryHistory`.

---

### `POST /api/v1/job/{job_id}/cancel`

Cancel a job. Uses the same mechanism as the `sprinkles kill` CLI command (`v100.KillJobWithClients`): tasks still `pending` are killed immediately and synchronously; tasks already `claimed`/`running`/`writing` are killed best-effort via a `kill_job` broadcast to workers, and converge to `killed` asynchronously as the owning worker observes the broadcast, cancels the task, and records it. This endpoint does not block waiting for that convergence — poll `GET /api/v1/job/{job_id}/summary` or watch `GET /api/v1/events`/subscriptions for the eventual `job_terminated` event to observe the job reach a terminal state.

Calling this on a job with no pending tasks (e.g. already fully running, or already terminal) is safe and idempotent.

**Path parameters**:

- `job_id` — required

**Request body**: none.

**Response** `200 OK`:

```json
{
  "job_id": "string",
  "killed_pending_tasks": "integer"
}
```

`killed_pending_tasks` is the number of tasks that were `pending` (no owning worker) and so were killed synchronously as part of this request; it does not count tasks killed later via the `kill_job` broadcast.

**Errors**: `404 NOT_FOUND` if the job doesn't exist. `500 INTERNAL_ERROR` if the Firestore update or Pub/Sub publish fails.

**Firestore**: `Jobs/{job_id}` — key lookup, to check existence. `Tasks` — queried for `job_id == {job_id} && status == pending`; each matching task is transitioned to `killed` (guarded against a concurrent claim).

**Pub/Sub**: publishes `{"type": "kill_job", "job_id": "string"}` to the shared `sprinkles-worker-in` topic (not a per-worker destination, since a job's tasks may be spread across many workers) — every worker with a task belonging to this job cancels it.

---

### `DELETE /api/v1/job/{job_id}`

Delete a job: move it to the `deleted` state, which takes it out of the default job list. Only a job that has already finished on its own can be deleted, and deleting is permanent — a deleted job can't be retried or brought back.

**Path parameters**: `job_id` — required. **Request body**: none.

**Response** `200 OK`:

```json
{ "job_id": "string", "state": "deleted" }
```

Idempotent: deleting an already-deleted job returns `200` with the same body.

**Errors**:

- `404 NOT_FOUND` if the job (its `JobSummary`) doesn't exist.
- `409 CONFLICT` if the job isn't deletable: its state is not `success`, `error`, `failed` or `killed` (cancel it and wait for it to finish first), or — because the summary only catches up with a retry once the monitor revives it — any of its tasks is still `pending`, `claimed`, `running` or `writing`. The message says which. Nothing is changed.
- `500 INTERNAL_ERROR` on a Firestore failure.

**Firestore**: one transaction on `JobSummary/{job_id}`: reads the summary, checks `state` (`monitor.CanDeleteJob`), queries `Tasks` (`job_id == {job_id} && status in (pending, claimed, running, writing)`, limit 1), and sets `state = deleted`. Nothing else is written: the `Jobs` document, the tasks, the GCS outputs (including `job_summary.json`) and the job's expiry are left as they are. No event is published and no `JobSummaryHistory` snapshot is written. The endpoint works with no monitor running; when one is, it leaves a deleted summary alone.

**Interactions**: `POST /api/v1/job/{job_id}/retry` on a deleted job is a `409`. `POST /api/v1/job` skips deleted jobs when looking for a live job with the same result path, so resubmitting a deleted job's name creates a **new** job (workers will still find and skip tasks whose `task_summary.json` already reports success, since the result path is the same).

---

### `POST /api/v1/job/{job_id}/retry`

Retry a job: put its `error`, `failed` and `killed` tasks back to `pending` so they run again. `success`, `pending` and in-flight (`claimed`/`running`/`writing`) tasks are never touched, so retrying a running job is safe (it just resets any failed tasks). Also used by `POST /api/v1/job` when a submission matches an existing job.

**Path parameters**: `job_id` — required. **Request body**: none.

**Response** `200 OK`:

```json
{ "id": "string", "retried": true, "resetTasks": "integer", "warning": "string (optional)" }
```

`resetTasks` may be 0 (nothing to retry). `warning` is set when tasks were reset but the job's workpool is `halted`, so they won't run until it is reset.

**Errors**: `404 NOT_FOUND` if the job doesn't exist or has expired. `409 CONFLICT` if the job has been deleted (deleted is final; submit the job again to create a new one). `500 INTERNAL_ERROR` on a Firestore/GCS failure. A failure part way is safe to retry: repeating the call resets whatever is left.

**Effects** (only if at least one task needed resetting, unless noted):

1. Deletes `{job result_path}/job_summary.json` from GCS (a missing object is fine) so GCS doesn't claim the job is complete. This needs the backend's credentials to have delete access on `SprinklesConfig.gcs_prefix`.
2. Resets the tasks in transactions of at most 200: `status=pending`, clears `failure_reason`, `exit_code`, `owning_worker_id` and `found_prior_result`, sets `last_updated`, and extends `expiry` by 7 days. Publishes a `task_state_update` event per task (`error|failed|killed` → `pending`).
3. Extends `expiry` (7 days) on `Jobs/{job_id}` and all of the job's `Tasks`.
4. Publishes `job_created` so the monitor provisions workers promptly. The monitor also uses this event to recompute the job's `JobSummary` if it is terminal (it otherwise only polls non-terminal summaries). `JobSummary` is never written by this endpoint, so it can briefly lag, or stay stale if the monitor misses the event.

**Request size**: the request blocks until every task has been reset.

---

### `GET /api/v1/job/{job_id}/summary`

Get a single job's current rolled-up state — the same shape as one element of `GET /api/v1/jobs`.

**Path parameters**:

- `job_id` — required

**Response** `200 OK`: see the `JobSummaryResponse` shape under `GET /api/v1/jobs` above.

**Errors**: `404 NOT_FOUND` if no `JobSummary` document exists for this job.

**Firestore**: `JobSummary/{job_id}` — key lookup.

---

### `GET /api/v1/job/{job_id}/summary-history`

Get the time-series of task-count snapshots for a job, useful for plotting a progress chart.

**Path parameters**:

- `job_id` — required

**Response** `200 OK` — array of JobSummaryHistoryResponse ordered by timestamp ascending:

```json
[
  {
    "job_id": "string",
    "workpool_id": "string",
    "timestamp": "RFC3339 timestamp",
    "state": "string",
    "tasks": [{ "state": "string", "count": "integer" }]
  }
]
```

**Firestore**: `JobSummaryHistory` — query `job_id == {job_id}`, order by `timestamp` asc.

---

### `GET /api/v1/job/{job_id}/tasks`

List the tasks belonging to a job, in a thin shape suited to progress/status views (for full task detail, see `GET /api/v1/task/{task_id}`).

**Path parameters**:

- `job_id` — required

**Query parameters**:

- `status` — optional, comma-separated list of task statuses. A single status is pushed into the Firestore query; multiple statuses are filtered client-side.
- `updated_after` — optional RFC3339 timestamp, filters to tasks whose `last_updated` is after it. Only pushed into the Firestore query when `status` selects at most one value; otherwise applied client-side (a task with a zero `last_updated` is never excluded by this filter; that only covers tasks written before `last_updated` was always set — see the invariant in [datamodel.md](datamodel.md#tasks-last-updated-invariant)).

**Response** `200 OK` — array:

```json
[
  {
    "task_id": "string",
    "task_index": "integer",
    "status": "string",
    "exit_code": "integer, omitted for pending/active tasks",
    "resource_usage": {
      "...": "see GET /api/v1/task/{task_id}; omitted if the task hasn't finished"
    }
  }
]
```

**Errors**: `400 BAD_REQUEST` for a malformed `updated_after` timestamp.

**Firestore**: `Tasks` — query `job_id == {job_id}`, optionally `status == {status}` and/or `last_updated > {updated_after}` per the rules above; no explicit ordering.

---

## Tasks

Tasks correspond to the `Tasks` Firestore collection.

### `GET /api/v1/task/{task_id}`

Get a single task's current state and metadata.

**Path parameters**:

- `task_id` — required

**Response** `200 OK`:

```json
{
  "task_id": "string",
  "task_index": "integer",
  "job_id": "string",
  "workpool_id": "string",
  "status": "string (pending | claimed | running | writing | success | error | failed | killed)",
  "command": ["string"],
  "docker_image": "string",
  "result_path": "string (GCS path, e.g. gs://bucket/path), omitted if empty",
  "log_path": "string (GCS path), omitted if empty",
  "owning_worker_id": "string, omitted if empty",
  "failure_reason": "string, omitted if empty",
  "labels": [{ "name": "string", "value": "string" }],
  "found_prior_result": "boolean, omitted unless true (task was skipped because a successful task_summary.json already existed)",
  "files_to_localize_manifest": "string (gs:// path), omitted if the task has no manifest",
  "vm_console_url": "string | omitted (GCP console link for the owning worker's VM; see below)",
  "exit_code": "integer, omitted for pending/active tasks",
  "resource_usage": {
    "start_time": "RFC3339 timestamp",
    "end_time": "RFC3339 timestamp",
    "elapsed_seconds": "float64",
    "exit_code": "integer",
    "oom_killed": "boolean",
    "container_memory_oom_kill_count": "integer, omitted if unavailable (includes OOM-killed children)",
    "container_cpu_usage_usec": "integer, omitted if unavailable",
    "container_cpu_user_usec": "integer, omitted if unavailable",
    "container_cpu_system_usec": "integer, omitted if unavailable",
    "container_cpu_throttled_usec": "integer, omitted if unavailable",
    "container_cpu_throttled_periods": "integer, omitted if unavailable",
    "container_memory_peak_bytes": "integer, omitted if unavailable",
    "container_memory_limit_bytes": "integer, omitted if unavailable",
    "container_memory_major_faults": "integer, omitted if unavailable",
    "container_memory_workingset_refaults": "integer, omitted if unavailable",
    "container_cpu_stall_some_usec": "integer, omitted if unavailable",
    "container_cpu_stall_full_usec": "integer, omitted if unavailable",
    "container_memory_stall_some_usec": "integer, omitted if unavailable",
    "container_memory_stall_full_usec": "integer, omitted if unavailable",
    "container_io_stall_some_usec": "integer, omitted if unavailable",
    "container_io_stall_full_usec": "integer, omitted if unavailable",
    "container_io_read_bytes": "integer, omitted if unavailable",
    "container_io_write_bytes": "integer, omitted if unavailable",
    "container_io_read_ops": "integer, omitted if unavailable",
    "container_io_write_ops": "integer, omitted if unavailable",
    "container_pids_peak": "integer, omitted if unavailable"
  }
}
```

`resource_usage` is omitted when absent (task has not yet completed). Any individual field within it is omitted when that metric could not be collected — the same nil-is-absent convention as `MetricSample`, see the conventions under [`GET /api/v1/task/{task_id}/log`](#get-apiv1tasktask_idlog). Field semantics and cgroup sources are documented in [datamodel.md](datamodel.md).

`vm_console_url` is populated by a second Firestore read of `Workers/{owning_worker_id}` to fetch its `instance_name`, parsed as `project/{project}/zone/{zone}/instance/{instance}` and rendered as `https://console.cloud.google.com/compute/instancesDetail/zones/{zone}/instances/{instance}?project={project}`. It's omitted whenever `owning_worker_id` is empty or the worker record can't be found/parsed.

**Errors**: `404` if not found.

**Firestore**: `Tasks/{task_id}` — key lookup, plus (when `owning_worker_id` is set) a key lookup on `Workers/{owning_worker_id}` for `vm_console_url`.

---

### `GET /api/v1/task/{task_id}/log`

Get streaming log and metric entries for a task. Both `log_update` and `metric_update` entries are stored in the `TaskLog` collection and returned together, distinguished by their `type` field.

Entries are a discriminated union: `content` is populated for `log_update`, and the nested `metric` object for `metric_update`. The metric payload is nested rather than flattened so a client can reuse a single metric type instead of carrying ~40 optional fields on the log branch.

**Path parameters**:

- `task_id` — required

**Query parameters**:

- `after` — optional RFC3339 timestamp; return entries with `timestamp > after`
- `types` — optional comma-separated filter: `log_update`, `metric_update`, or both (default: both)

**Response** `200 OK`:

```json
{
  "entries": [
    {
      "task_id": "string",
      "type": "string (log_update | metric_update)",
      "timestamp": "RFC3339 timestamp",

      "content": "string (only present when type == log_update)",

      "metric": {
        "task_id": "string",
        "type": "metric_update",
        "timestamp": "RFC3339 timestamp",
        "expiry": "RFC3339 timestamp",
        "metric_schema": "integer",
        "seq": "integer (0-based sample index within the task)",
        "final": "boolean (true for the single post-exit sample)",

        "host_cpu_user_pct": "float64, omitted if unavailable (% of total CPU across all cores)",
        "host_cpu_system_pct": "float64, omitted if unavailable",
        "host_cpu_idle_pct": "float64, omitted if unavailable",
        "host_cpu_iowait_pct": "float64, omitted if unavailable",
        "host_cpu_count": "integer, omitted if unavailable (number of logical cores backing the host_cpu_*_pct fields above)",
        "host_memory_total_bytes": "integer, omitted if unavailable",
        "host_memory_available_bytes": "integer, omitted if unavailable",
        "host_cpu_stall_some_usec": "integer, omitted if unavailable (cumulative microseconds)",
        "host_cpu_stall_full_usec": "integer, omitted if unavailable",
        "host_memory_stall_some_usec": "integer, omitted if unavailable",
        "host_memory_stall_full_usec": "integer, omitted if unavailable",
        "host_io_stall_some_usec": "integer, omitted if unavailable",
        "host_io_stall_full_usec": "integer, omitted if unavailable",
        "host_volumes": [
          {
            "location": "string",
            "total_bytes": "integer",
            "used_bytes": "integer"
          }
        ] /* omitted if empty */,

        "container_memory_current_bytes": "integer, omitted if unavailable",
        "container_memory_peak_bytes": "integer, omitted if unavailable",
        "container_memory_limit_bytes": "integer, omitted if unavailable",
        "container_cpu_usage_usec": "integer, omitted if unavailable (cumulative)",
        "container_cpu_user_usec": "integer, omitted if unavailable (cumulative)",
        "container_cpu_system_usec": "integer, omitted if unavailable (cumulative)",
        "container_cpu_throttled_usec": "integer, omitted if unavailable",
        "container_cpu_throttled_periods": "integer, omitted if unavailable",
        "container_memory_major_faults": "integer, omitted if unavailable",
        "container_memory_workingset_refaults": "integer, omitted if unavailable",
        "container_memory_oom_kill_count": "integer, omitted if unavailable",
        "container_pids_peak": "integer, omitted if unavailable",
        "container_cpu_stall_some_usec": "integer, omitted if unavailable",
        "container_cpu_stall_full_usec": "integer, omitted if unavailable",
        "container_memory_stall_some_usec": "integer, omitted if unavailable",
        "container_memory_stall_full_usec": "integer, omitted if unavailable",
        "container_io_stall_some_usec": "integer, omitted if unavailable",
        "container_io_stall_full_usec": "integer, omitted if unavailable",
        "container_io_read_bytes": "integer, omitted if unavailable",
        "container_io_write_bytes": "integer, omitted if unavailable",
        "container_io_read_ops": "integer, omitted if unavailable",
        "container_io_write_ops": "integer, omitted if unavailable"
      }
    }
  ],
  "next_after": "RFC3339 timestamp"
}
```

`next_after` is always present, formatted RFC3339 with nanoseconds, and is the timestamp of the last returned entry (or `now` when the result is empty). Use it as the `after` parameter of the next call to poll for new entries.

**Conventions clients must handle:**

- **A missing field means "unavailable", not zero.** A metric this kernel does not expose is omitted from the JSON entirely (Go's `*int64`/`*float64` fields encode as absent, not `null`, when nil), so it stays distinguishable from a genuine zero. Clients should render a missing field as a gap, **not** as `0` and not as `NaN`. Common causes: a kernel too old for a given cgroup file, a `cpu.pressure` file with no `full` line (widespread), an unlimited memory limit, cgroup v1, a container whose cgroup had already been torn down, or (for the `host_cpu_*_pct` fields specifically) the first sample of a task, which has no previous `/proc/stat` snapshot to difference against.
- **Stall counters are cumulative microseconds, not rates.** To chart a stall percentage or a CPU rate, difference consecutive samples and divide by the wall time between them; clamp negative deltas (counter reset) to a gap. Cumulative totals are stored deliberately: a decaying average has a ~10-second ramp and so is meaningless for a short task, whereas totals difference exactly over any interval and compose with the final post-exit sample without leaving a gap.
- **Sample spacing is non-uniform.** Sampling is adaptive — 1s after task start, doubling to a 60s ceiling — so charts need a time-scaled x-axis. A categorical axis would badly distort the early, most detailed part of every task.
- **Check `metric_schema`.** `TaskLog` entries live for 7 days, so after a worker rollout the collection contains both old and new layouts. A client that decodes an old sample into the current shape sees all zeros — a container that apparently used no CPU — so mismatched schemas must be skipped rather than displayed. The server already skips them; clients holding cached entries should too.
- **A very short task yields exactly one entry**, with `final: true` and `seq: 0`, since it finished before the first periodic sample. Charts should handle a single-point series.

**Errors**: `400` for malformed `after` timestamp. `500 INTERNAL_ERROR` if a `metric_update` document with the current `metric_schema` fails to decode. Documents with a different `metric_schema` are skipped with a log line, and don't cause an error.

**Firestore**: `TaskLog` — query `task_id == {task_id}` with `timestamp > after`, ordered by `timestamp` asc; `type == {type}` is pushed into the Firestore query only when `types` selects exactly one value, otherwise multiple types are filtered client-side (Firestore has no `in` query used here).

> **Change from old API**: The old API had two separate endpoints: `/task/{id}/log` (returning `content` entries) and `/task/{id}/metrics` (returning metric samples). In v100 both are stored in the same `TaskLog` collection with a `type` discriminator, so they are unified here. Clients that need only one type should pass `types=log_update` or `types=metric_update`.

---

### `GET /api/v1/metrics`

Metadata describing every metric a `metric_update` entry's `metric` object (the periodic per-task time series, `MetricSample`) and/or a task's `resource_usage` (the one-shot final summary, `ResourceUsage`) may carry, independent of any particular task's samples. A client uses this to build a metric picker (which metrics exist, human-readable names/descriptions, which units to label an axis with, whether to plot a value as-is, as a rate, or as a count-per-category) instead of hardcoding either struct's field list.

**Response** `200 OK`:

```json
{
  "metrics": [
    {
      "key": "host_cpu_user_pct",
      "name": "User CPU",
      "description": "Percentage of total CPU time across all host cores spent in user mode since the previous sample.",
      "units": "percent",
      "type": "gauge",
      "default_position": 1,
      "in_metric_sample": true,
      "in_resource_usage": false
    },
    {
      "key": "container_memory_peak_bytes",
      "name": "Container Memory (peak)",
      "description": "High-water mark of the container's memory usage over its lifetime so far.",
      "units": "bytes",
      "type": "gauge",
      "resource_usage_default_position": 2,
      "in_metric_sample": true,
      "in_resource_usage": true
    },
    {
      "key": "container_cpu_usage_usec",
      "name": "Container CPU",
      "description": "Cumulative CPU time consumed by the container.",
      "units": "usec",
      "type": "counter",
      "in_metric_sample": true,
      "in_resource_usage": true
    },
    {
      "key": "elapsed_seconds",
      "name": "Execution Time",
      "description": "Wall-clock duration of the task's container, end minus start.",
      "units": "seconds",
      "type": "gauge",
      "resource_usage_default_position": 1,
      "in_metric_sample": false,
      "in_resource_usage": true
    },
    {
      "key": "exit_code",
      "name": "Exit Code",
      "description": "The container's process exit code.",
      "units": "none",
      "type": "categorical",
      "in_metric_sample": false,
      "in_resource_usage": true
    }
  ]
}
```

Fields on each metric:

- `key` — matches the field's JSON name on `MetricSample` and/or `ResourceUsage` (see `in_metric_sample`/`in_resource_usage`), with one exception: `host_volumes` is an array, and each element yields two per-volume metric values at the sample level (`host_volume_total_bytes`, `host_volume_used_bytes`, each tagged with which volume by a `location` the client associates with that reading), rather than a single scalar field.
- `units` — `"percent" | "bytes" | "usec" | "count" | "seconds" | "none"`, the unit the _raw_ stored value is in. `"none"` is for `"categorical"` metrics, whose value is a label rather than a quantity.
- `type` —
  - `"gauge"`: the raw value is meaningful on its own at a single point in time — a percentage, a current byte count, a high-water mark like `container_pids_peak` or `container_memory_peak_bytes`.
  - `"counter"`: in a `MetricSample` time series, the raw value only ever grows, so a single reading says little on its own; clients should plot `Δvalue / Δtime` instead of the raw cumulative value, and label the rate `<units>/s`. In a `ResourceUsage` one-shot summary there's no second reading to difference against — it's just the cumulative total for that task's whole run, plotted as-is.
  - `"categorical"`: the value is one of a small set of discrete values (an exit code, a boolean) — plot a count of tasks per distinct value, not percentiles.
- `default_position` / `resource_usage_default_position` — each omitted entirely when this metric shouldn't be shown by default on that view (most metrics, most views). When present, a lower number means higher priority among the metrics a client shows without the user asking for more. This is a recommendation, not a requirement — clients may override it (e.g. an explicit user selection). Two separate fields, not one shared number space, because a metric can be `in_metric_sample` **and** `in_resource_usage` at once (most `container_*` counters are) with a different default-visibility answer on each view — e.g. `container_memory_peak_bytes` above is a default on the per-job distributions view (`resource_usage_default_position: 2`) but not on the per-task time series view (no `default_position` at all, which instead defaults to `container_memory_current_bytes`). `default_position` is the per-task time series (`MetricSample`) view's answer; `resource_usage_default_position` is the per-job distributions (`ResourceUsage`) view's.
- `in_metric_sample` / `in_resource_usage` — which of the two structs this key can appear on. A client filters this table by whichever one it's rendering: the per-task time series tab uses `in_metric_sample`, the per-job distributions tab uses `in_resource_usage`. Most `container_*` counters are true for both (both structs use the same field names for the ones they share).

**Firestore**: none — this is a static, hand-maintained table (`v100.MetricMetadataTable`), not read from a collection.

---

### `POST /api/v1/task/{task_id}/stream`

Request that the worker running this task begin streaming its log and metric entries to the `TaskLog` Firestore collection in real time. By default, workers buffer locally; this activates live streaming.

**Path parameters**:

- `task_id` — required

**Response** `204 No Content`

**Errors**: `404 NOT_FOUND` if the task doesn't exist. `400 BAD_REQUEST "task has no owning worker"` if the task's `owning_worker_id` is empty (nothing to route the message to). `500 INTERNAL_ERROR` if the publish fails.

**Firestore**: `Tasks/{task_id}` — key lookup, to read `owning_worker_id`.

**Pub/Sub**: Publishes a `stream_task_updates` control message. The backend publishes directly to a topic/publisher ID literally named `sprinkles-worker-in-{owning_worker_id}` (not a shared `sprinkles-worker-in` topic with a subscription filter) — i.e. the routing target is the per-worker string itself, resolved from the task's `owning_worker_id`.

Message payload:

```json
{ "type": "stream_task_updates", "task_id": "string" }
```

> **Change from old API**: The old endpoint published to `sprinkles-v6-task-in` with type `start_publishing`. The v100 equivalent is this endpoint, publishing message type `stream_task_updates` to the per-worker-named destination above. The routing changed: messages go to a destination keyed by the specific worker, not a global task topic. The backend must look up `owning_worker_id` from the Task document before publishing, so it can route to the right worker.

---

## Events

Events correspond to the `Events` Firestore collection, which is the durable audit log for everything published to the `sprinkles-events` Pub/Sub topic.

### `GET /api/v1/events`

Query the event log.

**Query parameters**:

- `after` — optional RFC3339 timestamp; return events with `timestamp > after`
- `before` — optional RFC3339 timestamp; return events with `timestamp <= before`
- `job_id` — optional; filter to events related to a specific job
- `workpool_id` — optional; filter to events related to a specific workpool
- `task_id` — optional; filter to events related to a specific task
- `types` — optional comma-separated list of event types: `worker_started`, `worker_stopped`, `task_state_update`, `job_created`, `job_terminated`, `workpool_state_change`, `batch_failed`, `batch_succeeded`, `workpool_incident`
- `order` — optional, `asc` (default) or `desc`
- `limit` — optional integer, default 1000, max 10000

**Response** `200 OK`:

```json
{
  "events": [
    {
      "event_id": "string",
      "type": "string",
      "timestamp": "RFC3339 timestamp",
      "expiry": "RFC3339 timestamp",
      "worker_id": "string, omitted if not applicable",
      "workpool_id": "string, omitted if not applicable",
      "task_id": "string, omitted if not applicable",
      "job_id": "string, omitted if not applicable",
      "old_state": "string, omitted if not applicable",
      "new_state": "string, omitted if not applicable",
      "state_message": "string, omitted if not applicable (carries the workpool_state_change message or the batch_failed reason)",
      "cleanly_terminated": "boolean, omitted if not applicable (worker_stopped only)",
      "incident_type": "string, omitted if not applicable (workpool_incident only) -- e.g. \"zombie\", \"over_provisioned\"; see the Events collection docs in datamodel.md for the full list"
    }
  ],
  "next_after": "RFC3339 timestamp (timestamp of last entry)"
}
```

Fields not applicable to an event's `type` are omitted, not `null`.

**Errors**: `400 BAD_REQUEST` for a malformed `after`/`before` timestamp or an invalid `limit`.

**Firestore**: `Events` — only one of `job_id`/`workpool_id`/`task_id` (in that priority order) is pushed into the Firestore query as an equality filter, to avoid needing a composite index for every combination; any remaining ID filter is applied client-side, but only for the `workpool_id`+`job_id` and `task_id`+`job_id` combinations — passing `workpool_id` and `task_id` together **without** `job_id` silently ignores the `task_id` filter. `types` is always filtered client-side, never pushed into the Firestore query. Ordered by `timestamp` (direction per `order`), limited per `limit`.

`next_after` is omitted when `order=desc` was requested, or when the result set is empty; otherwise it is always present.

> **Change from old API**: The old event documents were untyped property maps and included a `cluster_id` field. The v100 `EventRecord` struct uses `workpool_id` instead of `cluster_id`. The `task_id` filter is new — the old model did not index events by task.

---

## Event Streaming (Pub/Sub)

For real-time event delivery, clients can create a short-lived Pub/Sub subscription and poll it directly using their own bearer token.

### `POST /api/v1/subscriptions`

Create a new subscription to the `sprinkles-events` Pub/Sub topic.

**Query parameters**:

- `types` — optional comma-separated list of event types to filter on (e.g. `job_created,job_terminated`). If omitted, all event types are delivered.

**Response** `200 OK`:

```json
{
  "subscription_id": "string",
  "pull_url": "string (Google Pub/Sub pull endpoint)",
  "ack_url": "string (Google Pub/Sub acknowledge endpoint)",
  "authorization_token": "string (short-lived access token scoped to Pub/Sub)"
}
```

The subscription auto-expires after 24 hours. The `authorization_token` is a short-lived credential scoped to `https://www.googleapis.com/auth/pubsub`, generated by impersonating a dashboard service account.

**Errors**: `500 INTERNAL_ERROR` if the subscription can't be created, or the token can't be generated (e.g. `SprinklesConfig.subscriber_sa` is empty). In the token case the new subscription is deleted again.

**Pub/Sub**: Creates subscription `sprinkles-dash-{24 hex chars}` under the `sprinkles-events` topic, with a 24-hour expiration TTL and message retention and a 10-second ack deadline. If `types` is provided, applies a server-side filter: `attributes.type = "t1" OR attributes.type = "t2" ...`. `pull_url`/`ack_url` are `https://pubsub.googleapis.com/v1/projects/{project}/subscriptions/{id}:pull` / `:acknowledge`.

---

### `POST /api/v1/subscriptions/{subscription_id}/unsubscribe`

Delete a previously-created subscription.

**Path parameters**:

- `subscription_id` — required

**Response** `204 No Content`

**Errors**: `404 NOT_FOUND` if the subscription doesn't exist. `500 INTERNAL_ERROR` on any other Pub/Sub failure.

---

## Workers

Workers correspond to the `Workers` Firestore collection.

### `GET /api/v1/workpool/{workpool_id}/workers`

List active worker records for a workpool.

**Path parameters**:

- `workpool_id` — required

**Query parameters**:

- `status` — optional; `started` (default), `stopped`, or `all` for no status filter. Any other value is passed through as an equality filter, and so usually returns an empty list.

**Response** `200 OK` — array of WorkerRecord:

```json
[
  {
    "worker_id": "string",
    "workpool_id": "string",
    "batch_id": "string",
    "instance_name": "string",
    "status": "string (started | stopped)",
    "expiry": "RFC3339 timestamp",
    "heartbeat_expiry": "RFC3339 timestamp"
  }
]
```

**Firestore**: `Workers` — query `workpool_id == {workpool_id}`, plus `status == {status}` unless `status=all`.

> **New endpoint**: The old API had no direct worker listing. This endpoint is new and made possible by the `Workers` collection added in v100.

---

### `GET /api/v1/worker/{worker_id}`

Get a single worker record.

**Path parameters**:

- `worker_id` — required

**Response** `200 OK` — same shape as one element of `/workpool/{workpool_id}/workers` above.

**Errors**: `404` if not found.

**Firestore**: `Workers/{worker_id}` — key lookup.

---

## Server and Monitor Status

These endpoints describe the backend process itself rather than any Firestore entity. Error log and poller statistics are in-memory, so they reset when the process restarts. They have content only when the dashboard backend runs in the same process as the monitor (`sprinkles dev serve`). Under a standalone `sprinkles dev dashboard-backend`, the error log is always empty and `monitor/status` reports `available: false`.

### `GET /api/v1/version`

**Response** `200 OK`: `{ "version": "string" }`, the running binary's version (`dev.Version`).

---

### `GET /api/v1/config`

The `SprinklesConfig/default` document as loaded at backend startup, read-only. A change to the Firestore document isn't reflected here until the backend restarts.

**Response** `200 OK` (note the camelCase keys; the Firestore fields are snake_case):

```json
{
  "gcsPrefix": "string",
  "subscriberSA": "string",
  "sprinklesWorkerGCSPath": "string",
  "serviceAccount": "string",
  "region": "string",
  "zones": ["string"]
}
```

---

### `GET /api/v1/errors`

Recent errors from the monitor's background pollers (`monitor.ErrorLog`), so failures can be inspected without access to process logs. Holds the newest 2000 entries (`DefaultErrorLogCapacity`), oldest first.

**Response** `200 OK`:

```json
{ "errors": [{ "timestamp": "RFC3339 timestamp", "message": "string" }] }
```

---

### `GET /api/v1/errors/latest`

Just the newest error's timestamp, so the UI can cheaply poll for "new errors since you last looked".

**Response** `200 OK`: `{ "latest_timestamp": "RFC3339 timestamp | null" }` (`null` when the log is empty).

---

### `GET /api/v1/monitor/status`

What the monitor's background pollers have been doing, from its in-memory `monitor.PollerStats`.

**Response** `200 OK`:

```json
{
  "available": "boolean (false when no monitor runs in this process; the other fields are then empty/null)",
  "started_at": "RFC3339 timestamp | null",
  "pollers": [
    {
      "name": "string",
      "max_interval_seconds": "float64",
      "runs": "integer",
      "notification_runs": "integer (runs triggered by a Pub/Sub notification)",
      "timer_runs": "integer (runs triggered by the poll interval)",
      "failures": "integer",
      "consecutive_failures": "integer",
      "last_started": "RFC3339 timestamp | null",
      "last_finished": "RFC3339 timestamp | null",
      "last_success": "RFC3339 timestamp | null",
      "last_duration_ms": "integer",
      "last_error": "string",
      "last_error_at": "RFC3339 timestamp | null",
      "last_skipped": "RFC3339 timestamp | null (last run skipped because every workpool was idle; a poller that is only skipping is idle, not stalled)",
      "counters": { "<name>": "integer" }
    }
  ],
  "firestore_calls": [
    {
      "poller": "string",
      "collection": "string",
      "op": "string (get | query | aggregate | write | delete | listen | transaction | other)",
      "calls": "integer (RPCs)",
      "docs": "integer (documents read, i.e. billed reads, or written/deleted)"
    }
  ],
  "firestore_calls_since": "RFC3339 timestamp | null"
}
```

`firestore_calls` counts only the monitor's own Firestore traffic, not the dashboard backend's, since `firestore_calls_since`. Zero timestamps are rendered as `null`. `pollers` and `firestore_calls` are always arrays, never `null`.

---

## Data Model Inconsistencies and Gaps

This section summarises capabilities present in the old dashboard that cannot be directly implemented from the v100 data model without additions.

### Missing: WorkPool-level VM status detail

The old `ClusterStatus` document tracked per-pool VM-level detail: `instanceInUseCount`, `idleInstanceCount`, `orphanedTaskCount`, `preemptableInstanceCount`, `nonPreemptableInstanceCount`, along with a classification of failed batch submissions. This is now implemented: the `WorkPoolSummary` collection carries per-state VM/batch/task counts along with the mutable `state`/`state_message`/`last_incident_at`/`incident_count` fields. `WorkPools` holds only configuration, and the state fields are joined in by `GET /api/v1/workpools` and `GET /api/v1/workpool/{workpool_id}`. The counts are exposed via `GET /api/v1/workpool/{workpool_id}/summary` and its history via `GET /api/v1/workpool/{workpool_id}/summary-history`.

**Workaround, if finer detail than `WorkPoolSummary` provides is ever needed**: the `/workpool/{workpool_id}/batches` endpoint exposes raw `BatchAPIRequests` data. VM-level counts beyond what `WorkPoolSummary` tracks would still require querying the GCP Compute or Batch API at request time, as in the original backend.

### Missing: arbitrary Job metadata

The old `Job` document carried a `metadata` JSON blob and `kube_job_spec`. The v100 model does not have these. If they are needed, they must be added at submission time.

### Changed: log_path vs log_url

The old `Task.log_url` was a full HTTP URL. The v100 `Task.log_path` is a GCS path (`gs://bucket/key`). The backend should convert this to a signed URL or a GCS console URL before returning it to the dashboard.

### Changed: task metrics collection

The old backend had a separate `/task/{id}/metrics` endpoint backed by a `SprinklesV6TaskMetric` collection with periodic samples. In v100, periodic metric samples are stored as `metric_update` entries inside the `TaskLog` collection, and a final summary is stored as `Task.resource_usage`. `GET /api/v1/task/{task_id}/log` unifies both. Clients that previously polled `/metrics` should now poll `/task/{task_id}/log?types=metric_update`.

### Changed: stream task updates routing

The old `POST /task/{id}/subscription` published to a global `sprinkles-v6-task-in` topic. The v100 equivalent, `POST /api/v1/task/{task_id}/stream`, publishes a `stream_task_updates` message to a destination keyed by the specific worker (see that endpoint above for the exact routing). The backend must look up the task's `owning_worker_id` to find the correct worker.

### New: BatchAPIRequests

The v100 data model adds a `BatchAPIRequests` collection that has no equivalent in the old model. The `/workpool/{workpool_id}/batches` endpoint exposes this data and can replace some of the status information previously computed by polling GCP APIs.

### New: ResourceUsage on Task

The v100 `Task.resource_usage` sub-document provides a single post-run resource summary (CPU time, peak memory, block I/O, elapsed time, OOM flag). This is new information with no equivalent in the old model.
