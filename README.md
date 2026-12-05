<div align="center">

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/frontend/public/favicon.svg" width="72" alt="PyTaskQ logo" />

# PyTaskQ

**Background jobs for Python — simple to start, safe in production.**

Decorate a function, call `.delay()`, and watch it run in a live dashboard.<br/>
Async-first, self-hosted, built on FastAPI and Redis.

[![PyPI](https://img.shields.io/pypi/v/pytaskq?color=6366f1)](https://pypi.org/project/pytaskq/)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](https://pypi.org/project/pytaskq/)
[![CI](https://github.com/vrajpatelm/PyTaskQ/actions/workflows/ci.yml/badge.svg)](https://github.com/vrajpatelm/PyTaskQ/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-6366f1)](https://github.com/vrajpatelm/PyTaskQ/blob/main/LICENSE)

[Quick start](#quick-start) · [Dashboard](#the-dashboard) · [Accounts](#accounts) · [Configuration](#configuration) · [How it works](#how-it-works) · [API](#rest-api) · [Self-hosting](#self-hosting)

<br/>

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/hero.png" alt="The PyTaskQ dashboard in light and dark themes" width="100%" />

</div>

## Why PyTaskQ

- **Plain Python.** One decorator. Sync, `async def`, CPU-heavy and I/O-bound tasks each run in the right pool automatically.
- **See everything.** A live dashboard shows every job's arguments, timing, result and error, and lets you run, cancel and replay jobs.
- **Built for failure.** Retries with backoff, a dead-letter queue, crash recovery, fencing tokens, safe retries with idempotency keys and graceful shutdown come built in. A job that crashes every worker it touches is dead-lettered after three tries instead of taking the fleet down, and Redis failovers, full disks or another client's long script don't lose or repeat jobs. Tested by repeated break tests and a chaos soak test. [What PyTaskQ guarantees](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/GUARANTEES.md), stated plainly.
- **In control.** Report progress from a task, stop a running job, pause a queue, limit how many of a task run at once or how fast, and search every finished job.
- **Workflows.** Run jobs one after another or side by side and pass results on (`chain`, `group`), see the whole flow in the dashboard, and resume it after fixing a failed step. No result backend needed.
- **Fast on small servers.** On a 2-core server, 500 simultaneous users get a typical response in 16 ms, and the dashboard tells you which setting to change when it can't keep up.
- **Self-hosted.** Accounts, roles, invite links, HTTPS and backups are included. Redis is the only thing you need to run.

## Quick start

You need Python 3.10+ and Redis (`docker run -p 6379:6379 redis:7` is enough).

```bash
pip install pytaskq
```

**1. Write tasks**

```python
# tasks.py
from pytaskq import PyTaskQ

queue = PyTaskQ()

@queue.task(type="io", priority="high", max_retries=5)
def send_order_confirmation(order_id: int, email: str):
    """Email the order confirmation and receipt."""
    ...

@queue.task                      # async def is detected automatically
async def sync_inventory(sku: str):
    ...

@queue.task(cron="0 2 * * *", tz="Europe/London")   # 02:00 London time, once across all workers
def nightly_sales_report():
    ...

@queue.task(queue="images", type="cpu")   # its own queue: run it on a bigger machine
def make_thumbnail(path: str):
    ...
```

**2. Start a worker and the dashboard**

```bash
pytaskq worker    --app tasks:queue
pytaskq dashboard --app tasks:queue      # → http://localhost:8000
```

On first start, the dashboard prints a **setup code** in its log. Open the dashboard, enter the code and create your admin account.

**3. Queue jobs**

```python
await send_order_confirmation.delay(10481, email="ada@example.com")   # from async code
send_order_confirmation.delay_sync(10482, email="lin@example.com")    # from sync code

result = await queue.wait(task_id, timeout=30)   # {"status": "Success", "result": ..., "duration_ms": ...}
```

You can also queue jobs from the dashboard or over HTTP. Want to try it without writing code? Run `pytaskq worker --app pytaskq.task_registery:queue` and use the built-in demo tasks (`pip install "pytaskq[demo]"`).

## The dashboard

Live updates, light and dark themes, and a layout that works on phones.

**Jobs.** The lifecycle strip shows where every job is: scheduled, queued, running, succeeded or dead. Below it, filter recent jobs by status or task, or search by ID. Runs of the same job fold into one row, and the list holds still while you read it, with new jobs waiting behind a button.

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/dashboard-dark.png" alt="Jobs view with the lifecycle strip and a live job list" width="100%" />

**Job details.** Timings, the worker that ran it, attempts, arguments, progress, and the result or error. Waiting jobs can be cancelled and running ones stopped.

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/job-details.png" alt="Job detail panel with timings, arguments and result" width="100%" />

**Run a task.** Each task's form is built from its function signature: required fields, types, defaults, priority and delay.

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/run-task.png" alt="Run a task form generated from a function signature" width="100%" />

**Dead letters.** Jobs that failed every retry, with their last error. Replay them once the cause is fixed.

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/dead-letters.png" alt="Dead letters with their errors and replay buttons" width="100%" />

**Workers.** Host, load, jobs done and failed, pool sizes, uptime, heartbeat health and PyTaskQ version.

**History.** Search every kept finished job (50,000 by default) by text, outcome, task, queue and time.

**Workflows.** Every workflow's stages and steps at a glance, why it stopped, and buttons to retry its failed steps or cancel it.

**Queues.** How many jobs wait in each queue and how many workers serve it, with a button to pause and resume each one.

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/workers.png" alt="Worker fleet with health and throughput" width="100%" />

**Settings.** Your account and API tokens, your team (for admins), and **Performance**: whether the server is keeping up, what it turned away in the last 15 minutes, and which setting to change, ready to copy.

## Accounts

PyTaskQ has its own accounts, so you can expose it safely without an external service.

<table>
<tr>
<td width="60%" valign="middle">

**First start.** A one-time setup code is printed in the server log. Only someone with access to the server can create the first admin.

Lost it? Run `pytaskq users setup-code`. For automated installs, set `PYTASKQ_ADMIN_USER` and `PYTASKQ_ADMIN_PASSWORD` instead.

</td>
<td width="40%" align="center">
<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/setup.png" alt="First-run setup screen" width="300" />
</td>
</tr>
</table>

**Your team.** Admins send single-use invite links (valid 7 days), change roles and disable accounts from *Settings → Team*.

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/team.png" alt="Team settings with roles and an invite link" width="100%" />

| Role | Can |
|---|---|
| **Viewer** | See jobs, workers and dead letters |
| **Operator** | Also run, cancel, replay and delete jobs |
| **Admin** | Also invite people, change roles and disable accounts |

- **Scripts** use a personal API token from *Settings → API tokens*: `Authorization: Bearer ptq_…`. The token has its owner's role.
- **Locked out?** Run `pytaskq users reset-password NAME` on the server. `pytaskq users list | create | set-role | delete | setup-code` cover the rest.
- **Security.** Passwords are hashed with scrypt. Only SHA-256 hashes of sessions, invites and tokens are stored. Cookies are `HttpOnly` and `SameSite`, other websites can't use them, and failed sign-ins are throttled per user and per IP. Serve the dashboard over HTTPS in production.
- **Local development:** `PYTASKQ_AUTH=off` turns sign-in off. Never use it on a server others can reach.

## Configuration

| Task option | Default | What it does |
|---|---|---|
| `type` | `"async"` for `async def`, else `"cpu"` | `"cpu"` process pool · `"io"` thread pool · `"async"` event loop |
| `priority` | `"default"` | `"high"`, `"default"` or `"low"`, within its queue |
| `queue` | `"default"` | Named queue: only workers serving it run the task ([queues guide](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/QUEUES.md)) |
| `max_retries` | `3` | Retries with jittered backoff before dead-lettering |
| `timeout` | `300` s | Stop and retry an attempt after this long, counted from when it starts ([how each task type is stopped](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/WORKERS.md)) |
| `cron` | — | 5-field cron schedule |
| `tz` | `CRON_TIMEZONE` (UTC) | Time zone the cron schedule is read in, e.g. `"Asia/Kolkata"` |
| `catch_up` | on | After an outage, run the latest missed cron tick once ([missed runs](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/QUEUES.md#missed-runs-and-catch-up)) |
| `max_concurrency` | — | At most this many running at once, across all workers |
| `rate_limit` | — | At most this many starts, across all workers: `"10/s"`, `"100/m"`, `"1000/h"` |
| `name` | function name | Registered task name |

Inside a task, `pytaskq.progress(40, "loading")` reports progress and `pytaskq.cancelled()` tells a long IO task it was cancelled. Everything about writing tasks: [docs/TASKS.md](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/TASKS.md).

App-wide defaults: `PyTaskQ(default_priority="low", default_queue="emails", max_retries=5, timeout=60)`.

Every server setting is an environment variable or a line in `.env`, and all of them are documented in [`.env.example`](https://github.com/vrajpatelm/PyTaskQ/blob/main/.env.example). The ones you'll most likely change are `REDIS_URL`, `MAX_RETRIES`, `TASK_TIMEOUT`, `QUEUE_CAPACITY` and `WORKER_IO_WORKERS`. For heavy traffic, [docs/PERFORMANCE.md](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/PERFORMANCE.md) explains which setting fixes what, with measurements from a 2-core server and a load test you can run on yours.

| Command | Purpose |
|---|---|
| `pytaskq worker --app m:queue [--queues a,b] [--cpu-workers N --io-workers N] [--name w1]` | Run a worker (serves its tasks' queues unless `--queues` says otherwise) |
| `pytaskq dashboard [--app m:queue] [--port 8000] [--workers N]` | Dashboard and REST API |
| `pytaskq tasks --app m:queue` | List tasks and their settings |
| `pytaskq users …` | Manage accounts from the server |
| `pytaskq ping` | Check Redis and count workers |

## How it works

<img src="https://raw.githubusercontent.com/vrajpatelm/PyTaskQ/main/docs/images/architecture.svg" alt="PyTaskQ architecture" width="100%" />

1. **Reliable pop.** A worker atomically moves a job into its own processing list, so a crash never loses it.
2. **Crash recovery.** Workers send a heartbeat every 10 s from a thread of their own. An elected leader re-queues work from any worker that has been silent for 30 s; a worker with a `WORKER_NAME` re-queues its own unfinished work the moment it restarts. A CPU task whose process dies (say, out of memory) fails on its own, and a fresh process takes its place.
3. **Fencing tokens.** A Lua script only accepts results carrying the current token, so a late result from a hung worker can't overwrite a newer one.
4. **Retries, then dead letters.** Failures back off with jitter. After `max_retries`, the job is dead-lettered with its last error.
5. **Graceful shutdown.** Ctrl+C gives running jobs 30 s to finish, then puts any that are still running back at the front of their queue.
6. **Safe outbound calls.** Webhooks (`on_success_url=`) are signed with HMAC and retried. Use `pytaskq.net.assert_safe_url` to block requests to private networks.
7. **Safe retries.** Send an `Idempotency-Key` header (or `delay(..., idempotency_key=…)`) and a retried submission returns the original job instead of queueing a second one.
8. **Tracing (optional).** Set `OTEL_EXPORTER_OTLP_ENDPOINT` and one OpenTelemetry trace follows each job from the request that queued it through every attempt, in Jaeger, Grafana Tempo, Honeycomb or Datadog.
9. **Named queues.** Put a kind of work on its own queue (`queue="images"`) and give it its own workers (`--queues images`). Each queue has its own capacity, and the dashboard flags a queue no worker serves.
10. **Polite under load.** When workers fall behind, new jobs get `429` with `Retry-After` instead of Redis filling up, and *Settings → Performance* says what to change.
11. **Instant pickup, flat memory.** Idle workers wake the moment a job arrives (a few milliseconds), and only the newest `FINISHED_JOBS_KEPT` finished jobs are kept, so Redis memory doesn't grow with traffic.
12. **Fair priorities.** High jobs go first most of the time, but default and low ones still move (`PRIORITY_WEIGHTS=6,3,1`).
13. **Production Redis.** Redis Sentinel for automatic failover, `REDIS_WAIT_REPLICAS` so a queued job is on two machines, and `REDIS_KEY_PREFIX` to share one Redis. Warnings when Redis is set up to lose data. ([REDIS.md](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/REDIS.md))
14. **Watchable.** `/metrics/prometheus` for Grafana and alerts; the dashboard warns when workers run different versions or settings, or scheduled runs were missed.

[docs/ARCHITECTURE.md](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/ARCHITECTURE.md) explains each part in detail: what's stored in Redis, the life of a job, and what happens when things go wrong. [docs/WORKERS.md](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/WORKERS.md) covers what a worker does with your task code: timeouts for each task type, crashes, stopping, and a checklist for tasks that behave well.

## REST API

Interactive docs are served at `/docs`, and the full reference is in [docs/API.md](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/API.md). Every route except `/health` and sign-in needs a session or API token.

| Method | Route | |
|---|---|---|
| `POST` | `/task/enqueue` | Queue a job (`task_name`, `args`, `kwargs`, `priority`, `delay_seconds`). Optional `Idempotency-Key` header |
| `GET` | `/task/{id}` | Status, timings, result or error |
| `POST` | `/task/{id}/cancel` | Cancel a waiting job, or stop a running one |
| `GET` | `/tasks` | Recent jobs, filterable by status and task |
| `GET` | `/tasks/history` | Search finished jobs (text, status, task, queue, time) |
| `GET` / `POST` | `/queues`, `/queues/{name}/pause`, `/queues/{name}/resume` | Queues, and pausing them |
| `GET` | `/metrics/prometheus` | Prometheus metrics |
| `GET` / `POST` | `/workflows`, `/workflows/{id}`, `/workflows/{id}/cancel`, `/workflows/{id}/retry` | Workflows |
| `GET` | `/metrics`, `/system/workers`, `/dlq` | Queue, worker and dead-letter state |
| `GET` | `/system/performance` | Refused requests and tuning suggestions |
| `POST` | `/dlq/replay/{id}`, `/dlq/retry_all` | Replay dead letters |

## Self-hosting

Run the official image `ghcr.io/vrajpatelm/pytaskq` (amd64 and arm64) on your own server. The production setup in [`deploy/`](https://github.com/vrajpatelm/PyTaskQ/tree/main/deploy) includes:

- **HTTPS** via Caddy, with an automatic Let's Encrypt certificate.
- **A private, password-protected Redis.** Only ports 80 and 443 are public.
- **Automatic backups** every 6 hours, plus a one-command restore.

```bash
cd deploy && cp .env.example .env     # set PYTASKQ_DOMAIN and REDIS_PASSWORD
docker compose -f docker-compose.prod.yml up -d
```

For your own tasks, build a worker image on top of the official one:

```dockerfile
FROM ghcr.io/vrajpatelm/pytaskq:0.7
COPY tasks.py .
CMD ["pytaskq", "worker", "--app", "tasks:queue"]
```

Upgrading from 0.3.1 (the previous release on PyPI)? Read [docs/UPGRADING.md](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/UPGRADING.md) first. The full guide covers backups, restoring, upgrades, monitoring, high availability and a security checklist: [docs/DEPLOYMENT.md](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/DEPLOYMENT.md). For local development, `docker compose up --build` in the repo root starts Redis, the dashboard, a worker and Jaeger.

## Development

```bash
pip install -e ".[dev,demo]"
pre-commit install           # ruff, mypy and file checks before each commit
python -m pytest             # in-memory via fakeredis; tests needing a real redis-server skip without one
mypy                         # type check

cd frontend && npm ci
npm run build                # builds the dashboard into pytaskq/static/ (not committed; needed once)
npm run lint                 # Oxlint with Cloudflare's preset (Node.js 22.18+)
npm run dev                  # dashboard with hot reload; talks to `pytaskq dashboard` on :8000
```

Platforms: Linux in production (CI and the Docker images are Linux, amd64 and arm64); Windows for development. macOS is checked in CI but not yet supported.

See [TASKS](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/TASKS.md), [WORKFLOWS](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/WORKFLOWS.md), [GUARANTEES](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/GUARANTEES.md), [QUEUES](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/QUEUES.md), [WORKERS](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/WORKERS.md), [REDIS](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/REDIS.md), [UPGRADING](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/UPGRADING.md), [CONTRIBUTING](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/CONTRIBUTING.md), [ARCHITECTURE](https://github.com/vrajpatelm/PyTaskQ/blob/main/docs/ARCHITECTURE.md) and the [CHANGELOG](https://github.com/vrajpatelm/PyTaskQ/blob/main/CHANGELOG.md).

## License

MIT
