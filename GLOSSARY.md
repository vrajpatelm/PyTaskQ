# Glossary

The words PyTaskQ's code and docs use for its own ideas.

- **Job**: one call of a task, queued to run. It keeps its id through every retry.
- **Task**: the function a job calls, registered with `@app.task(...)`.
- **Attempt**: one try at running a job's code. A job with 2 retries has at most 3 attempts, not counting runs repeated after a worker died.
- **Outcome**: how an attempt ended (succeeded, failed, timed out, cancelled), as data that is ready to save.
- **Place**: where an attempt's code runs: a CPU process, an IO thread or the event loop.
- **Defer**: a popped job doesn't run now and goes back to wait. It isn't an attempt and uses no retry.
