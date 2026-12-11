# Sprinkles

Sprinkles, or "sprinkles" for short, makes it easy to submit ad-hoc batch
jobs — run the same (or parametrized) command across many tasks, packaged as
a Docker image — on a pool of preemptible-first Google Compute Engine VMs,
without hand-managing VM lifecycle, retries, or preemption.

The implementation lives entirely under [`cli/`](cli): a single static Go
binary (`sprinkles`) that acts as the CLI, the worker process that runs on
each VM, and the control plane — `sprinkles serve`, which runs the
autoscaling/watchdog monitor and the dashboard-backend (REST API + dashboard
UI) together in one process. It replaced an earlier Python CLI
implementation, which has been removed from the repo.

## Repository layout

| Path                      | What it is                                                                                                                                                                               |
| ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`cli/`](cli)             | The Go implementation: CLI (`submit`/`kill`), `worker`, `serve` (monitor + dashboard-backend), and `dev` subcommands. See `cli/*.go`, `cli/dev/`, `cli/monitor/`.                        |
| [`dashboard/`](dashboard) | The React/Vite dashboard frontend. Built and embedded into the `sprinkles` binary (see `build.sh`); run standalone via `npm run dev` for local frontend development.                 |
| [`docs/`](docs)           | All current documentation — architecture (arc42), design docs, and the remote-deployment guide. Start at [`docs/README.md`](docs/README.md).                                             |
| [`examples/`](examples)   | Pre-v100 example job specs. Predate the Go rewrite and aren't verified against it — treat as inspiration, not working examples.                                                          |
| `start-dashboard-emu.sh`  | Runs the stack locally against Firestore/Pub-Sub emulators (dashboard-backend, dashboard dev server, and a synthetic load generator in place of a real monitor) — no GCP project needed. |

## Building

```
./build.sh
```

Produces one self-contained binary — `bin/sprinkles-linux-amd64-<version>`
— with `worker`, `submit`, `kill`, `serve`, and `dev ...` subcommands
(`./bin/sparkles --help`), with the dashboard UI embedded. The same binary
bootstraps worker VMs and is deployed as the control plane; needs Node/npm in
addition to Go, since it builds the frontend. `<version>` defaults to
`git describe --tags --always --dirty`, or pass one explicitly:
`./build.sh v1.2.3`.

For quick local iteration on Go code only (skips the frontend build, and
serves a placeholder page instead of the real UI at `/`), plain
`go build -o bin/sparkles ./cmd/sparkles` from `cli/` still works.

See [docs/deploying-dashboard-backend.md](docs/deploying-dashboard-backend.md)
for deploying the built binary, and `upload-worker-binary.sh` for
publishing it to the GCS path worker VMs bootstrap from.

## Running locally

`./start-dashboard-emu.sh` builds the binary and brings up the
dashboard-backend, dashboard dev server, and a synthetic load generator
against local Firestore/Pub-Sub emulators — no GCP project or credentials
required. `start.sh` is the equivalent for a real GCP project: it runs
`sprinkles serve` plus the frontend dev server (reads
`cli/sample-config.json`, requires `gcloud` auth).

## GCP projects: control and target

Sprinkles can involve up to two kinds of GCP project:

- **Control project (C)** — required. Home of sprinkles's own state and
  plumbing: the Firestore database (jobs, tasks, workpools, API keys,
  `SprinklesConfig`), the Pub/Sub topics, and the GCS bucket (results, logs,
  and the staged worker binary). `sprinkles serve` (monitor + dashboard
  backend) runs against this project, and worker VMs talk back to it to claim
  tasks and report state. Workpools run here by default.
- **Target project (T)** — optional, one per project you want to run
  workloads in. A workpool with `projectID = T` creates its GCP Batch jobs
  and worker VMs in T instead of C, so compute is billed to, quota'd against,
  and isolated within T, while all coordination state stays in C. Use this
  when different teams/billing accounts need their own compute, or to keep
  worker VMs out of the control project. If you only have one project, skip
  this; everything lives in C.

Both setups need `gcloud` installed and authenticated
(`gcloud auth login`) as an identity with admin access (e.g. Owner) on the
project(s) involved, and the project must have billing enabled.

### Setting up the control project

1. **Bootstrap the project** (one-time, run from the repo root as an admin):

   ```
   ./setup-control-project.sh --project <C> [--service-account-name sprinkles] [--key-file ./sprinkles-sa-key.json]
   ```

   This enables the required APIs (Firestore, Pub/Sub, Batch, Compute,
   Logging, Storage, IAM), ensures a `default` VPC and an IAP-only SSH
   firewall rule exist, creates the `sprinkles` service account, grants it
   the roles it needs (plus the self-grants for impersonation and
   "act as"), and writes a key for it to the key file. The key is broadly
   privileged within the project — keep it safe and rotate it if it leaks.
   The script is idempotent.

2. **Create the sprinkles resources**, now running as that service account:

   ```
   export GOOGLE_APPLICATION_CREDENTIALS=$PWD/sprinkles-sa-key.json
   ./bin/sprinkles dev bootstrap-project \
     --project <C> \
     --region <gcp-region> \
     --bucket <new-bucket-name> \
     --service-account sprinkles@<C>.iam.gserviceaccount.com \
     --admin-user <your-name-or-email>
   ```

   This creates the Firestore database and composite indexes (which build
   asynchronously — check with `gcloud firestore indexes composite list
   --project=<C>`), the GCS bucket, the Pub/Sub topics, and the
   `SprinklesConfig` (default region and zones are looked up from
   `--region`), and mints an initial API key. **The API key is printed only
   once; save it.**

3. **Publish the worker binary** to the path workers bootstrap from:

   ```
   ./build.sh && ./upload-worker-binary.sh initial gs://<bucket>/bin/sprinkles-linux-amd64-initial
   ```

4. **Run the control plane**: `./bin/sprinkles serve --project <C>` (see
   [docs/deploying-dashboard-backend.md](docs/deploying-dashboard-backend.md)
   for deploying it somewhere permanent).

At this point you can submit jobs whose workpool runs in C itself.

### Setting up a target project

Do this for each additional project T that should host workers. The control
project must already be set up (steps 1–2 above), since the script grants
cross-project access to resources created there.

```
./setup-target-project.sh --sprinkles-project <C> --target-project <T> \
  [--service-account-name sprinkles] [--worker-service-account-name sprinkles-worker]
```

Run it as an identity with admin access on **both** projects. It:

- enables the Batch, Compute, Logging, Storage, and IAM APIs on T and
  ensures T has a `default` VPC and the IAP-only SSH firewall rule;
- creates a **worker service account** in T (`sprinkles-worker@<T>`) — the
  identity worker VMs run as. It lives in T so that attaching it to VMs in T
  doesn't run into `iam.disableCrossProjectServiceAccountUsage` org policy;
- grants C's `sprinkles` service account the roles it needs in T to create
  and manage Batch jobs and VMs, read logs, and use GCS, plus permission to
  act as the worker service account;
- grants the worker service account access to T's Batch/logging/storage and,
  back in C, to Firestore, Pub/Sub, and GCS;
- lets T's Batch service agent publish to C's `batch-api-notifications`
  topic, so the monitor gets state changes pushed instead of falling back to
  slower polling. (If that topic doesn't exist yet because step 2 hasn't been
  run, the script warns; re-run it after bootstrapping C.)

Then point a workpool at the target project:

```
workpool.projectID = <T>
workpool.serviceAccount = sprinkles-worker@<T>.iam.gserviceaccount.com
```

## Submitting a job against a real GCP project

Once `sprinkles serve` is running against a real project
(see [docs/deploying-dashboard-backend.md](docs/deploying-dashboard-backend.md)
for the one-time `sprinkles dev create-topics` / `set-config` / `add-api-key`
setup):

```
SPRINKLES_API_KEY=<api-key> ./bin/sprinkles submit --url http://localhost:8080 job.json
```

See [docs/design/dashboard-api.md](docs/design/dashboard-api.md) for the
full REST API and [docs/design/datamodel.md](docs/design/datamodel.md) for
the job/task/workpool data model.

## Documentation

Start at [docs/README.md](docs/README.md) for the full index: arc42
architecture docs, design docs, and the deployment guide.
