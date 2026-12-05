# Contributing to PyTaskQ

Thank you for your interest in contributing to this project! Please review the guidelines below to help make the process smooth and productive.

---

## 🛠️ Local Development Setup

1.  **Fork & Clone**: Clone the repository to your local machine.
2.  **Environment Setup**:
    ```powershell
    python -m venv .venv
    .venv\Scripts\Activate.ps1
    pip install -e ".[dev,demo]"
    ```
3.  **Configure** — copy the template and fill in values; every variable is documented in the file:
    ```powershell
    cp .env.example .env
    ```
4.  **Local Services**: Ensure a local Redis server is active on `localhost:6379`.
5.  **Dashboard**: the built bundle isn't in git. Build it once (and after frontend changes):
    ```powershell
    cd frontend; npm ci; npm run build      # writes pytaskq/static/
    ```
    Lint it before a PR that touches `frontend/` (CI runs the same command). It needs Node.js 22.18 or later, which can read the `oxlint.config.ts` file:
    ```powershell
    cd frontend; npm run lint               # Oxlint with Cloudflare's preset, type-aware
    ```
    The rules come from `@cloudflare/oxlint-config`; `frontend/oxlint.config.ts` adds the dashboard's own settings, and any rule kept off says why there.
6.  **Checks on every commit**:
    ```powershell
    pre-commit install          # ruff, mypy, whitespace and YAML/TOML checks before each commit
    ```

Platforms: Linux is the production target (CI, Docker images). Windows works for development; tests that need a real `redis-server` skip there, so run them in WSL or Linux before a PR that touches the worker.

---

## 📐 Coding Standards

*   **PEP 8**: Follow standard PEP 8 naming and formatting practices for Python.
*   **No hardcoded secrets or hosts**: API keys, master keys, and target hosts come from environment variables (see `.env.example`). Never commit real keys — `.env` is gitignored for a reason.
*   **Single source of truth for limits**: enforcement paths and reporting paths (`/metrics`) must read the same config constant (e.g., `QUEUE_CAPACITY`) — never a second literal.
*   **Asynchronous Code**:
    *   Always use non-blocking libraries (e.g., `redis.asyncio` for Redis).
    *   Avoid calling blocking I/O functions directly within the primary worker event loop; run them within a `ThreadPoolExecutor` or `ProcessPoolExecutor` via `loop.run_in_executor`.
*   **Security-sensitive handlers**: any handler that fetches a user-supplied URL MUST go through `assert_safe_url()` in `pytaskq/net.py`.
*   **Permissions**: every new API route must declare who may call it with `Depends(require("viewer" | "operator" | "admin"))`.
*   **Documentation**: Document any changes made to APIs, workers, or helper functions. Ensure inline docstrings describe non-trivial implementations.

---

## 📚 Documentation Rules

*   **Markdown lives in [`docs/`](.)**, except `README.md` and `CHANGELOG.md` in the repo root.
*   When you change code behavior, update the matching doc in the same PR:
    *   API changes → `API.md`
    *   Queue/worker/retry behavior → `ARCHITECTURE.md`
    *   Config variables (add/remove/rename) → `pytaskq/core/config.py` + `.env.example` (and `SHARED` in `pytaskq/core/fleet.py` if every process must use the same value)
    *   Bug fixes / features → `CHANGELOG.md` (under the next version)

---

## 🧪 Testing Guidelines

Any bug fix or new feature must include corresponding tests inside the `tests/` directory.

*   The full suite uses **fakeredis** (with Lua support via `fakeredis[lua]`) — no real services needed:
    ```powershell
    python -m pytest    # must be green before any PR (CI runs it on every push)
    ```
*   Write isolated tests using `fakeredis` where possible.
*   **A test must run PyTaskQ's own code.** Don't copy a piece of the worker into the test and run the copy against fakeredis: such a test passes even when the real code is broken. Call the real function (`worker.handle_task`, `worker.recovery.recover_worker`, a Lua script from `pytaskq.worker_scripts`) or run a real worker (`worker.consumer_task()`, or the `fleet` fixture with real processes).
*   For connection errors, crashes and races, inject the fault into the real code path: patch `r.eval` to fail on the Nth call, kill a worker process, or move a job's fence. `tests/test_worker_edges.py` and `tests/test_v070.py` show the pattern.
*   Name a test after the behaviour it protects (`test_an_idle_worker_never_leaks_a_job_slot`), and check it can fail: break the code it guards once, and see it go red.
*   To patch a worker setting, patch the module that reads it: configuration is on `worker.conf` (`patch.object(worker.conf, "TASKS", …)`), a run's state on `worker.run`, and module constants on their module (`worker.leader.PROMOTE_BUDGET`).
*   New URL-fetching behavior needs a case in `tests/test_ssrf_guard.py`.
*   Coverage must stay at or above the floor CI enforces (84%, branch coverage, on Linux with a real Redis):
    ```powershell
    python -m pytest --cov --cov-report=term
    ```
*   Types: `mypy` must pass (configured in `pyproject.toml`; CI runs it).

---

## 📬 Pull Request Process

1.  Create a branch for your work (e.g. `feature/matrix-optimization` or `bugfix/redis-backoff`).
2.  Commit changes with clear and descriptive commit messages.
3.  Run the full test suite and `pre-commit run --all-files`, and update the affected docs (see Documentation Rules).
4.  Submit a Pull Request targeting the `main` branch. Describe the changes, why they are needed, and how you verified them.
