Common utility functions in `utils.h`, message helpers in `msg.h`.

All text messages are `\n`-terminated (handled by `send_msg()` / `recv_msg()`).
Any binary or raw-byte payload immediately following a header is sent with `send_bytes()` and read with `recv_bytes()` (skip if size is `0`).

## Discovery (UDP)

Worker to Scheduler: `WORKER CON`
Client to Scheduler: `CLIENT CON`
Scheduler replies: `SCHEDULER <ip> <port>`

## Handshake (TCP, first message only)

Client to Scheduler: `CLIENT USER <username>` -> Scheduler replies: `SCHEDULER LOGIN`
Worker to Scheduler: `WORKER SETUP <cores> <ram> <gpu>` -> Scheduler replies: `SCHEDULER <id>` where id is worker id assigned

After the handshake, communication is asynchronous:
- The scheduler may push `EVENT ...` to a client at any time (never in the middle of a multi-part reply).
- The client must distinguish `EVENT ...` lines from command replies.
- Workers do not wait for replies to `HEARTBEAT`, `OUTPUT`, `DONE`, or `FAIL`.
- If a worker loses its TCP connection to the scheduler, it kills its running jobs, runs discovery again, and re-registers as a new worker with a new ID.

## Client to Scheduler

- Submit:
  - Request: `SUBMIT <binary> <cores> <ram> <time> <prio> <gpu>`
  - Reply: `JOB <job_id>` or `QUEUE_FULL`

- Nodes:
  - Request: `NODES`
  - Reply: `WORKERS <count>` followed by `<count>` no of lines:
    `<id> <status> <free_cores> <cores> <free_ram> <ram> <free_gpu> <gpu> <jobs>`
    (`<status>` is one of `ALIVE`, `SUSPECTED`, `DEAD`, `DRAINING`)

- Status:
  - Request: `STATUS <job_id>`
  - Reply: `STATUS <job_id> <state> <worker_id> <user> [<fail_reason>]`
    (`<worker_id>` is `-1` if unassigned, displayed as `None`; `<fail_reason>` is present when `<state>` is `FAILED` or `FAILED_PERMANENT` and may contain spaces)
  - Error: `ERROR Job <job_id> not found`

- Logs:
  - Request: `LOGS <job_id>`
  - Reply: `LOGS <job_id> <nbytes>` followed immediately by `<nbytes>` raw bytes (no raw bytes if `nbytes == 0`)
  - Error: `ERROR Job <job_id> not found`

- Cancel Job:
  - Request: `CANCEL <job_id>`
  - Reply: `CANCELLED <job_id>`
  - Error: `ERROR Job <job_id> not found` or `ERROR Job <job_id> cannot be cancelled (state: <state>)`

## Scheduler to Client (Async)

- Event:
  - `EVENT <message>`
  - Client prints `[Event] <message>` immediately, even while idle at `client>` or waiting for a reply.
  - Heartbeat & fault-tolerance events sent to affected job owners:
    - `EVENT WARNING: Worker <id> SUSPECTED (missed heartbeat).`
    - `EVENT WARNING: Worker <id> DEAD.`
    - `EVENT Job <job_id> (attempt <n>) moved back to QUEUED.`
    - `EVENT Job <job_id> (attempt <n>) RUNNING on Worker <id>.` (for retries where `<n> > 1`)
    - `EVENT Job <job_id> FAILED_PERMANENT (exceeded 3 retry attempts).`

## Scheduler to Worker

- Dispatch Job:
  - `JOB <job_id> <bin_path> <cores> <ram> <time> <gpu> <username> <file_size>`
  - Followed immediately by `<file_size>` raw bytes sent in chunks via `send_bytes()`.
  - If `<file_size>` is `0` (e.g., bare PATH command like `ls`), no raw bytes follow and the worker runs `<bin_path>` directly via `execvp()`.

- Cancel Job
  - `CANCEL <job_id>`
  - Worker should SIGKILL and reap it with waitpid()

## Worker to Scheduler

- Heartbeat (sent every 2 seconds):
  - `HEARTBEAT <cpu_load> <running_jobs>`
  - `<cpu_load>`: floating-point CPU utilization in `[0.0, 100.0]` (e.g. `getloadavg()` / cores * 100, capped at 100).
  - `<running_jobs>`: integer count of currently running jobs on the worker.
  - Timeout behavior on scheduler:
    - 1 missed heartbeat (~2s; 2.5s with grace) -> `SUSPECTED` (no new jobs assigned).
    - Receiving a `HEARTBEAT` while `SUSPECTED` -> returns to `ALIVE`.
    - 3 consecutive missed heartbeats (~6s; 6.5s with grace) or TCP disconnect -> `DEAD` (scheduler shuts down the socket and rescues `RUNNING` jobs up to 3 total attempts, or marks them `FAILED_PERMANENT`).

- Output Chunk (sent roughly every 500 ms while running, plus final flush before `DONE`/`FAIL`):
  - `OUTPUT <job_id> <nbytes>`
  - Followed immediately by `<nbytes>` raw bytes via `send_bytes()`.

- Job Completed (exit code 0):
  - `DONE <job_id>`

- Job Failed (non-zero exit, signal, timeout, etc.):
  - `FAIL <job_id> <exit_code> <reason>`
  - `<exit_code>` is the process exit code (or `-1` if killed by signal/timeout); `<reason>` is the rest of the line and may contain spaces.

- Drain
  - `DRAIN`