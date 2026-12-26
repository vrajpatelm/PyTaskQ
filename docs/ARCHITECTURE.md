# How PyTaskQ works

PyTaskQ runs Python functions in the background. Your app queues a job, a worker runs it, and the dashboard shows what happened. This page explains the moving parts, where each one lives in the code, and how they keep jobs safe when things go wrong.

## The pieces

```
 your app ──.delay()──────────┐
                              ▼
 browser / scripts ──HTTP──▶ API + dashboard ──▶ Redis ◀── worker(s)
                             (pytaskq dashboard)          (pytaskq worker)
```

- **Your app** queues jobs with the SDK (`task.delay()`), which writes straight to Redis. No HTTP hop.
- **Workers** (`pytaskq worker --app tasks:queue`) take jobs from Redis and run them. Run as many as you like, on any machine that reaches Redis.
- **The API and dashboard** (`pytaskq dashboard`) is a FastAPI server with a React dashboard. People and scripts use it to queue, watch, cancel and replay jobs. It's optional for your app, which can queue jobs without it.
- **Redis** holds everything: queues, job records, accounts and statistics. It is the only service PyTaskQ needs.

## Where things live in the code

| Path | What it does |
|---|---|
| `pytaskq/app.py` | The SDK: `PyTaskQ()`, `@queue.task`, `.delay()`, `.schedule()`, `.apply_async()`, `.delay_sync()`, `queue.wait()` |
| `pytaskq/core/queueing.py` | Everything that writes a job to Redis: named queues, enqueue (with idempotency keys), cancel, job history, the task registry, counting jobs |
| `pytaskq/worker/` | The worker, one module per job: |
| &nbsp;&nbsp;`conf.py` | Its configuration: tasks, queues, name, limits (set once per process; every module reads it at call time) |
| &nbsp;&nbsp;`state.py` | The run's state, in one object (`run`); `run.reset()` starts a new run with every field at its default |
| &nbsp;&nbsp;`lifecycle.py` | Start (startup checks), the main loop that takes jobs, shutdown |
| &nbsp;&nbsp;`runner.py` | One job from popped to saved: may it run, then recording its outcome (success, retry or dead letter, cancel), progress |
| &nbsp;&nbsp;`attempt.py` | Running a job's code once, in a CPU process, an IO thread or on the event loop, and turning what it did into an `Outcome`. Doesn't use Redis |
| &nbsp;&nbsp;`admission.py` | Whether a job may start now: `rate_limit`, `max_concurrency`, an unknown task, a stuck pool. A "not now" is a `Defer` |
| &nbsp;&nbsp;`recovery.py` | Putting jobs back on their queues: a dead worker's, this worker's own at a stop, lost pop replies |
| &nbsp;&nbsp;`heartbeat.py` | The heartbeat thread and its watchdogs (blocked or frozen event loop, hung Redis connections) |
| &nbsp;&nbsp;`leader.py` | Leader election, cron (with time zones), moving due delayed jobs and retries, the dead-worker sweep |
| &nbsp;&nbsp;`retry.py` | Retrying a job's outcome write until Redis answers |
| `pytaskq/worker_scripts.py` | The worker's Lua scripts (each one atomic step in Redis), with their KEYS/ARGV contracts |
| `pytaskq/packing.py` | Turning what a task returned or raised into plain data (`Returned`, `Raised`), in the thread or process where it ran |
| `pytaskq/pools.py` | Where task code runs: one process per CPU job (stopped at its timeout, replaced if it dies) and IO threads |
| `pytaskq/core/clock.py` | Redis's clock, used for every time another machine compares against |
| `pytaskq/core/redis_health.py` | Is Redis safe? Memory and eviction checks, the data-loss marker, and the "works when Redis is full" rule for scripts |
| `pytaskq/main.py`, `pytaskq/api/v1/` | The API: jobs, dead letters, workers, metrics, sign-in, the live WebSocket |
| `pytaskq/core/auth.py`, `core/dependencies.py` | Accounts, sessions, API tokens, invites, roles |
| `pytaskq/core/redis_client.py` | The shared Redis connection pool (and Redis Sentinel) |
| `pytaskq/core/keys.py` | Every key name, with the optional `REDIS_KEY_PREFIX` |
| `pytaskq/core/fleet.py` | Comparing workers' versions and shared settings |
| `pytaskq/context.py` | What a running task can ask: `progress()`, `cancelled()`, `current_task_id()`; calling task code safely (`call_task`) |
| `pytaskq/workflows.py` | Workflows: `chain`, `group`, the step-done script, the sweep for lost stages |
| `pytaskq/services/prometheus.py` | `/metrics/prometheus` |
| `pytaskq/core/pressure.py`, `services/performance.py` | Counting refused requests, and the advice in *Settings → Performance* |
| `pytaskq/services/live.py` | Live dashboard updates |
| `pytaskq/tracing.py` | Optional OpenTelemetry tracing |
| `pytaskq/net.py` | Webhook URL safety checks |
| `frontend/` | The dashboard (React + Vite), built into `pytaskq/static/` (not committed: CI, releases and the Dockerfile build it) |

## Inside the worker: three rules that keep it simple

**A run's state is one object.** Everything a running worker keeps in memory (the jobs it holds, its
`max_concurrency` leases, its paused queues, its timers) is a field of `pytaskq.worker.state.run`. A new
run calls `run.reset()`, which rebuilds every field from its default. Adding state means adding a field;
there's no separate reset list to forget.

**Every "not now" is a `Defer`.** Before a job starts, and right as it starts, the worker checks whether
it may run here and now: does this worker have the task, is its previous attempt still running, is it
its `rate_limit` turn, is there a `max_concurrency` place, is there a free thread, did another worker
take it over meanwhile. Each check that says no raises a `Defer` (in `admission.py`) that says where the
job goes instead: back to the delayed set until a time, into the task's waiting line, back on its queue,
or (a stale copy) dropped. `runner._run` applies it in one place. A `Defer` never uses one of the job's
retries, and it always gives back the job's `max_concurrency` place.

**Every attempt ends as an `Outcome`.** Task code runs in a CPU process, an IO thread or on the event loop.
`attempt.run()` hides which: it runs the code with its timeout and cancel requests and returns how it
ended, with the result as it will be stored or the error as text. The task's function is wrapped in
`packing.Packed`, which does that work where the task ran, so a big result or a slow error message never
holds up the event loop, and the task's own objects never cross from a CPU process. The runner saves that and never touches
what the task returned or raised. A rule about results, errors or timeouts belongs in `attempt.py`, and
`tests/test_attempt.py` checks each one in all three places.

## What's in Redis

With `REDIS_KEY_PREFIX=shop`, every key below (and the pub/sub channel) starts with `{shop}:`. Without it, they have exactly these names.

| Key | Type | Holds |
|---|---|---|
| `queue:high`, `queue:default`, `queue:low` | List | Jobs waiting on the `default` queue, one list per priority |
| `queue:{name}:{priority}` | List | Jobs waiting on another named queue (e.g. `queue:images:high`) |
| `pytaskq:queues` | Set | Queue names in use (at most `MAX_QUEUES`; unused ones are forgotten) |
| `pytaskq:install` | Hash | Marker key: if it vanishes while PyTaskQ runs, Redis lost its data |
| `processing_queue:{worker}` | List | Jobs a worker is running right now (its safety net if it crashes) |
| `delayed_tasks` | Sorted set | Scheduled jobs and retries, scored by the time they're due |
| `dlq` | List | Dead letters: jobs that failed every retry, with their last error, and "(invalid job)" entries (the newest `DLQ_LIMIT`) |
| `task:{id}` | Hash | One job's record: status, the job itself (`payload`, which holds its arguments), timings, result or error, `recoveries` (times its worker died while running it). Kept while the job waits or runs; expires `RESULT_TTL` (a day) after it finishes. Rebuilt from the job if it vanished while the job ran |
| `running:{id}` | String | An IO attempt that timed out is still running in its thread; its retry waits until this is gone (deleted when the thread returns, else expires) |
| `tasks:recent` | List | The newest `HISTORY_LIMIT` job ids, for the Jobs list |
| `pytaskq:finished` | Sorted set | Finished jobs by finish time. Beyond `FINISHED_JOBS_KEPT`, the oldest are removed together with their records. Searched by the History tab |
| `pytaskq:wake:{queue}` | List | Wake-up tokens: queueing a job pushes one, an idle worker waits on them (at most 100 per queue) |
| `pytaskq:paused` | Hash | Paused queues, with who paused them and when |
| `cancel:{id}` | String | A request to stop a job. Deleted when the job is cancelled, succeeds or is dead-lettered, and when its id is reused or replayed; otherwise expires after a week |
| `limit:running:{task}`, `limit:waiting:{task}` | Sorted sets | `max_concurrency` leases, one per running attempt (renewed by the worker's heartbeat; `<id>@promoted` = a place kept for the job that waited longest), and the jobs waiting in line, oldest first |
| `limit:turns:{task}`, `limit:started:{task}` | Sorted set, String | `rate_limit` turns reserved per job (a cancelled job's turn is removed) and the time of the latest real start |
| `wf:{id}`, `wf:{id}:results:{stage}`, `pytaskq:workflows` | Hash, Hash, Sorted set | A workflow (plan, stage, counts, status), each stage's results, and the list of workflows |
| `pytaskq:workflows:running` | Sorted set | Running workflows, scored by when their stage started (or was last swept), so the leader's sweep reads only the ones that may be stuck |
| `pytaskq:cron:skipped` | Hash | Cron ticks skipped because their queue was paused, or because the previous run was still going (`overlap=False`) |
| `pytaskq:cron:last` | Hash | The job id each cron task's latest tick queued (to tell whether runs overlap) |
| `pytaskq:cron`, `pytaskq:cron:missed` | Hash | The latest tick handled for each scheduled task, and how many runs each missed |
| `fence:{id}` | String | The job's fence token (see *Fencing* below) |
| `active_workers`, `worker:{id}` | Sorted set, Hash | Which workers are alive (heartbeat, on Redis's clock), and each one's counters, health, version and shared settings |
| `pytaskq:workers` | Set | Every worker that may own a `processing_queue`, so the leader also finds the lists of workers that stopped without a heartbeat |
| `pytaskq:leader_lock`, `cron_lock:{task}:{tick}` | String | Which worker runs the background loops (10 s, renewed every second, handed over on a clean stop); one run per cron tick (kept 3 hours) |
| `pytaskq:registry`, `pytaskq:registry:seen` | Hash, Sorted set | Tasks that running workers (and a dashboard started with `--app`) advertise, and when each was last advertised |
| `pytaskq:registry:workers` | Sorted set | When a running worker (not the dashboard) last advertised each task: decides whether a job for an unknown task waits for one |
| `idempotency:{key}` | String | Which job an `Idempotency-Key` created. Expires after `IDEMPOTENCY_TTL` (a day) |
| `stats:completed`, `stats:failed` | String | All-time totals. Everything else the dashboard counts is read from the lists above |
| `stats:pressure:{minute}` | Hash | Requests turned away, and jobs handed back, per minute |
| `auth:*` | various | Users, sessions, API tokens and invites (secrets stored only as SHA-256 hashes) |
| `events:global` | Pub/sub channel | "Something changed": wakes up open dashboards |

## The life of a job

```mermaid
stateDiagram-v2
    [*] --> Queued : .delay() or POST /task/enqueue
    [*] --> Scheduled : with a delay
    Scheduled --> Queued : due time reached
    Queued --> Processing : a worker takes it
    Processing --> Success : finished (result saved)
    Processing --> RetryScheduled : failed or timed out, retries left
    Processing --> DeadLetter : failed, no retries left
    RetryScheduled --> Queued : after a backoff delay
    DeadLetter --> Queued : replayed from the dashboard or API
    Queued --> Cancelled : cancelled
    Scheduled --> Cancelled : cancelled
    RetryScheduled --> Cancelled : cancelled
    Processing --> Cancelled : cancelled (stopped by its worker)
    Success --> [*]
    Cancelled --> [*]
```

1. **Queueing.** One Lua script checks the idempotency key and (for the API) the queue's capacity, then pushes the job onto its queue's priority list (or into `delayed_tasks`), creates its `task:{id}` record, adds it to the history and announces the change. Because it's one step, `QUEUE_CAPACITY` is exact even under hundreds of parallel requests. Before that, the API checks in one round trip that the task exists and accepts the arguments given. Jobs over `MAX_PAYLOAD_BYTES` are refused.
2. **Taking a job.** A worker only takes jobs from the queues it serves (by default, the queues its own tasks live on) that aren't paused. A Lua script tries the priorities in the order the `PRIORITY_WEIGHTS` cycle gives for this turn (6 of 10 turns start with `high` by default), taking turns between queues at the same priority, skips paused queues, and moves the job into the worker's own `processing_queue` in the same step. A job is never only in the worker's memory. When there's nothing to take, the worker blocks on its queues' wake-up tokens (`BLPOP`), so a new job starts within milliseconds.
   If the task has `rate_limit` or `max_concurrency` and it isn't its turn yet, the job goes back to `delayed_tasks` until its turn, without using a retry.
3. **Running it.** Each task runs where it belongs: `async def` tasks on the worker's event loop, `type="io"` tasks in threads, and `type="cpu"` tasks in separate processes (separate cores, no GIL), one job per process. A worker holds up to *CPU processes + IO threads* jobs at once (`WORKER_CPU_WORKERS`, `WORKER_IO_WORKERS`). A job waits for a free process or thread, and only then is it marked *Processing* and its `timeout` starts. At the timeout a CPU job's process is stopped and replaced, an async task is cancelled, and an IO thread (which Python can't stop) keeps its slot until its code returns. [WORKERS.md](WORKERS.md) has the details.
4. **Success.** One Lua script checks the fence token, saves the result (results over `MAX_RESULT_BYTES` are replaced by a note), starts the record's `RESULT_TTL`, and removes the job from the processing list. If Redis can't be reached at that moment, the worker keeps the result and retries until it can. If the job had an `on_success_url`, a signed webhook delivery is queued as a follow-up job.
5. **Failure.** The worker schedules a retry after a random backoff of 1 to 30 seconds (decorrelated jitter, so many failing jobs don't all retry at the same moment). After `max_retries` the job becomes a dead letter, with its last error. Recording this and removing the job from the processing list are again one script.

## Running more than one worker

- **Heartbeats.** Every worker refreshes its entry in `active_workers` every 10 seconds, from a thread of its own with its own Redis connection, so a task that blocks the event loop doesn't make a healthy worker look dead. An entry older than `WORKER_HEARTBEAT_TTL` (30 s) means the worker is gone. The same thread warns when the event loop is blocked and names the task.
- **One clock.** Heartbeats, retry times and schedules use Redis's clock (`TIME`), so machines whose clocks disagree still agree on who is alive and what is due.
- **One leader.** The background loops run on a single worker at a time, elected with a Redis lock that expires if the leader dies (taken and renewed by one Lua script, so a leader can't renew someone else's lock). The loops are: moving due scheduled jobs and retries onto their queues (in batches of 500, and only while a queue is below `QUEUE_CAPACITY`), starting cron jobs, and recovering jobs from workers that are gone.
- **Recovering jobs.** A job of a gone worker goes back to the front of its own queue, at its own priority, in one Lua script that does nothing if the job has just finished or failed. Workers that stopped without a heartbeat but still list jobs are found too. A worker with a fixed `WORKER_NAME` puts back its own unfinished jobs the moment it restarts. Every 30 s, each worker also checks its own processing list: an entry it doesn't hold at two checks in a row (Redis moved the job there but the reply was lost) goes back on its queue.
- **Named queues.** Each task lives on a queue and each worker serves a set of queues, so a kind of work can have its own workers ([QUEUES.md](QUEUES.md)). Every path a job takes keeps its queue: retries, crash recovery, dead-letter replays, cancellation, webhook follow-ups and cron.
- **Cron.** Schedules are read in the task's `tz` (default `CRON_TIMEZONE`, UTC), not the machine's clock. Each run is claimed with a `SET NX` lock keyed by the local clock time, so a scheduled task runs once per tick across the whole fleet, and once when clocks go back. The lock, the job's record and the push are one script, so a fast worker can't finish the job before its record exists. The leader remembers the latest tick it handled for each task (`pytaskq:cron`), so ticks that passed while no worker was running are noticed, counted and logged, and the latest one runs late (`catch_up`).
- **Cancelling a running job.** The API sets `cancel:{id}`; the worker running the job checks once a second for its own jobs and stops it (process stopped, coroutine cancelled, or thread abandoned), then records `Cancelled` in one script that checks the fence token.
- **Progress.** `progress()` stores the newest value in the worker's memory; the worker writes it to the job's record about once a second, only while the job is still running there.
- **Fleet check.** Workers advertise their version and shared settings in their heartbeat; the dashboard compares them with its own.
- **Workflows.** A finishing step runs `STEP_DONE_SCRIPT`: it records the result and, only for the last step of a stage, moves the workflow to the next stage; the worker then queues that stage's steps with fixed ids (`<workflow>.<stage>.<index>`), on the queue and priority fixed for each step when the workflow started. A step's job doesn't carry the previous result: the worker reads it from `wf:{id}:results:{stage}` right before running the step. Cancelling a workflow sets a cancel request for every remaining step id, which the start script checks. The leader's sweep reads `pytaskq:workflows:running` for stages that haven't moved for 30 s (500 per round, oldest first), counts steps that finished without telling the workflow (from the `wf_result` kept on their job) and queues steps that were never queued; steps already counted are skipped. Nothing polls.
- **Lost replies.** redis-py re-sends a command when the connection drops after sending it. The scripts recognise their own repeat: the enqueue script by a per-call nonce stored in the record, the outcome scripts because the job is no longer in the processing list and the record already shows the outcome. Taking a job can't recognise its repeat, so a job moved by a pop whose reply was lost is found by the worker's own-list check (see *Recovering jobs*).
- **A worker without the task.** If two apps share a queue, a worker can take a job whose task it doesn't have. It hands the job back (through the delayed set) for a worker that has it, for up to 10 minutes, without counting a retry.
- **Task registry.** Each worker advertises its tasks every minute, so the dashboard can build its *Run a task* forms and the API can reject unknown task names. Workers running different apps are all listed, and a task drops out about 5 minutes after nothing advertises it.

## Ownership: why a stale attempt can't change a job

Sometimes two attempts at the same job exist at once: a worker hangs and its job is recovered elsewhere or dead-lettered, or an attempt times out but its code keeps running. One rule, in one Lua helper (`OWNER_LUA`) shared by the success, failure and cancel scripts, decides whether an attempt may record an outcome:

- **It still holds the job**: its entry is in its own `processing_queue`. Taking a job away (recovery, dead-lettering after `MAX_RECOVERIES`, handing it over) removes that entry, so an attempt that lost its job changes nothing, whatever path took it.
- **Or it already recorded this outcome**: a re-sent script after a lost reply. Each attempt has an id, stored on the record as `outcome_of`, so a repeat is recognised by identity, not guessed from the status.
- **Or Redis lost everything about the job** (no record, no fence): no other attempt can exist, so the record is rebuilt.

A job Redis lost *before* it started (it was waiting in the worker for a free slot) is adopted: the start script finds no record, so the worker lists the job as its own again and writes the record back, then starts it.

**An id used again starts clean.** A job's keys don't expire together: its fence, its entry in the finished-jobs list and a cancel request can outlive its record. The enqueue script therefore removes the fence and the entry whether or not an old record is there, every way a job ends removes its cancel request, starting a workflow removes requests left for its step ids, and the history limit deletes only records of finished jobs.

Each job also has a **fence token** that goes up whenever the job is taken away from an attempt (in the same script, before anything else) or an attempt times out. Starting a job and writing progress check it, so a stale attempt doesn't start or report progress either.

## The API

- **Sign-in on every request** is one Redis call (a Lua script resolves the session or token to its user). Nothing is cached, so revoking a token, disabling a user or changing a role takes effect on the next request.
- **Roles.** Viewers can read everything, operators can also run, cancel and replay jobs, and admins can also manage people. Cookie-authenticated writes from other websites are refused, and cookies are never accepted cross-origin unless the origin is listed in `ALLOWED_ORIGINS`.
- **Redis connections** come from a pool (`REDIS_MAX_CONNECTIONS`, default 200 per process). When they're all busy, a request waits up to `REDIS_POOL_TIMEOUT` seconds for one instead of failing.
- **Saying no politely.** When the queues hold `QUEUE_CAPACITY` jobs, new ones get `429`. When Redis can't be reached in time, requests get `503`. Both carry `Retry-After`, are logged with the reason, and are counted for *Settings → Performance*.
- **Idempotency keys.** A job sent with an `Idempotency-Key` is queued once. The key check and the enqueue happen in one atomic step, so even simultaneous retries create one job.
- **Live updates.** Each API process keeps one Redis subscription to `events:global`, and each open dashboard is refreshed at most `LIVE_UPDATES_PER_SECOND` times a second, however fast jobs change.
- **More cores.** `pytaskq dashboard --workers N` runs several API processes.

## Tracing (optional)

With `OTEL_EXPORTER_OTLP_ENDPOINT` set, one OpenTelemetry trace follows each job. A queued job is JSON in Redis, with no HTTP headers to carry a trace, so the trace context travels inside the job as `trace_carrier`:

```
POST /task/enqueue        (API, continues the caller's traceparent)
  └─ enqueue send_email   (writes trace_carrier into the job)
       └─ run send_email  (worker, one span per attempt)
            └─ enqueue _deliver_webhook → run _deliver_webhook
```

Spans record task names, job ids, attempts, workers, route patterns and status codes, never URLs, headers, bodies or job arguments.

## What happens when things go wrong

| What goes wrong | What PyTaskQ does |
|---|---|
| A worker crashes or loses power | The job is still in its `processing_queue`. When its heartbeat stops, the leader puts the job back at the front of its queue and raises its fence token. With a `WORKER_NAME`, the restarted worker does this itself at once. |
| A CPU task's process dies (out of memory, a C extension crash) | That job fails with `ProcessCrashed` and is retried; a new process takes the slot. Other jobs carry on. |
| A job hangs | The attempt is abandoned at its `timeout` (a CPU job's process is stopped), the token goes up, and a retry is scheduled. If hung IO code ever finishes, its result is dropped. If every IO thread is stuck, the worker leaves IO jobs for other workers. |
| An `async def` task blocks the event loop | The heartbeat (its own thread) keeps the worker alive, so the job isn't started a second time elsewhere. The log, the Workers tab and *Settings → Performance* name the task. |
| A "dead" worker comes back while its job runs elsewhere | Its stale result and its stale failure are both ignored (fencing). The job runs to completion once. |
| A job keeps failing | Retries with jittered backoff, then a dead letter with the last error. Replay it from the dashboard once the cause is fixed. Two people replaying it at once still queue it once. |
| Redis is down when a job finishes | The worker keeps the outcome in memory and saves it once Redis is back. |
| Something that isn't a valid job reaches a queue | It becomes an "(invalid job)" dead letter with the text that was sent, instead of vanishing. |
| Jobs arrive faster than workers finish them | Each queue absorbs bursts up to `QUEUE_CAPACITY`, then new API jobs for it get `429` with `Retry-After`. Other queues aren't affected. *Settings → Performance* suggests what to change. |
| Jobs wait in a queue no worker serves | The dashboard marks the queue, and *Settings → Performance* says which worker to start. Their records don't expire while they wait. |
| A task returns a huge result, or is sent huge arguments | Results over `MAX_RESULT_BYTES` aren't stored (the job still succeeds); jobs over `MAX_PAYLOAD_BYTES` are refused. |
| A client isn't sure its job was queued | It resends with the same `Idempotency-Key` and gets the original job back. |
| Redis is busy or briefly down | API requests wait for a connection, then answer `503` with `Retry-After`; a connection Redis closed is replaced and the request retried. Workers pause and retry until Redis is back. Open dashboards show "Redis unreachable" and resume by themselves. |
| Redis is full (`maxmemory`) | New jobs get `503 Redis is full`. Workers, including ones starting now, keep taking and finishing jobs, which frees memory: the scripts that do that start with a write that needs no memory, which Redis always lets a script complete. |
| Redis is set to evict keys, or loses its data | Logged at startup, in `/health` and in *Settings → Performance*. Lost data is noticed through a marker key, and a new setup code is printed so the admin can be created again. See [REDIS.md](REDIS.md). |
| No worker runs when a cron tick is due | The missed runs are logged and counted; the latest one runs when a worker is back (`catch_up`). |
| Workers run different versions or settings | The dashboard logs it and shows it in *Settings → Performance*. |
| The Redis primary fails (with Sentinel) | PyTaskQ asks the Sentinels for the new primary and carries on within seconds; with `REDIS_WAIT_REPLICAS`, every confirmed job is on the replica. |
| Ctrl+C or `docker stop` | The worker stops taking jobs and gives running ones `WORKER_SHUTDOWN_GRACE` (30 s) to finish. Whatever is still running is stopped and put back at the front of its queue. |
