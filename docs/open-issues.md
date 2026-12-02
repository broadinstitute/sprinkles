
Bug: I see a larger than expected number of "pending" workers on dashboard. I think the calculation for the work pool summary may be counting pending as something like requested_workers - running_workers, when it should be more like requested_workers - running_workers - terminated_workers.


Gap: submit API update to pass in environment variables for tasks. Requires changes to worker and submit api

Scenerio 1: I'm submitting a job with 100 tasks. I want a max of one worker so that I can 
confirm that things are working and then I want to set the max to 100.

Scenario 2: I submit a job with 100 tasks and I want all to run in parallel. I want preemptable nodes to be used. But if tasks get preempted twice, I want to start provisioning non-preemptable nodes.

Scenario 3: If I submit 20 jobs, each with one task, I want to be able to run them all in parallel.




The behavior we'd like is something like:
- There's a max number of workers (could be max for project? per pool?)
- if I submit 10 jobs to the same pool, where each job specified it wants a max of 1 

GCS generation pinning. GCSFileSource records a generationID, but sprinkles downloads source without a generation. If the object is overwritten between get_source and task start, the task sees different content than the cache key says. dsub has the same gap. Would sprinkles accept gs://b/o#<generation>, or a generation field on FileToLocalize?

Everything in the work dir gets uploaded, including scratch and intermediate files. That's fine for correctness, but it could be slow and costly for jobs that write large temp files. Is an upload allow-list (e.g. outputs: [paths] per task) something sprinkles would add? We know exactly which files we want.

Workpool reuse. With no explicit workpool.id, the ID is a hash of the spec, so the same config reuses the same pool. That seems ideal for us, since one runtime config maps to one pool. Is there anything to watch for, e.g. a pool stuck halted after earlier failures, which would make our job hang? Should the runtime check GET /workpool/{id} state while waiting and fail fast if it's halted?

If we have a series of jobs flow in, the workpool gets stuck at 1 worker.

What happens is:
1. a job of 5 tasks is submitted, and so the workpool creates a request for 5 workers.
2. workers run tasks and all but 1 exit
3. A second job comes in wanting another 5 workers.
4. Resizer sees that there is a batch job request for 5 workers, so it does nothing, when what we want it to do is make a second request for 4 more workers.

To fix this, I think we somehow need to adjust the "Expected VM" count down whenever a worker terminates.

Eventually, when the workpool fully terminates, the problem will resolve itself.

----

Job page is still awkward. Something like "show active jobs and jobs which recently completed. Recent could be the last 20 jobs, or "last hour" would be a better default.

The re-try job thing is a nuisance in development. Maybe only enable for prod runs?  ( I don't recall what this is referring to )

Add flag to control streaming of logs. (Check on firestore costs)

## Low priority

Phase 3 of retry: (Optimization) We can short circuit a few steps. Primarily we can test to see if the job was run in its entirity. If so, just create a synthentic job was no tasks and report success. Also could put a check of GCS files into re-submission logic and only create new tasks for tasks which did not complete successfully.

Add support for custom metrics? (probably best to skip... but could be handy. Need motivating usecase to prototype)

Would enable jobs to be able to periodically checkpoint. (Checkpointing directly to GCS would probably be better...) Regardless, this mechanism would be helpful for detecting expired tasks which actually already have been run.
