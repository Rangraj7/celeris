Common utility functions in `utils.h`, message helpers in `msg.h` (`MSG_MAX_LEN` = 4096).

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
- Workers do not wait for replies to `HEARTBEAT`, `OUTPUT`, `DONE`, `FAIL`, or `DRAIN`.
- If a worker loses its TCP connection to the scheduler unexpectedly, it kills its running jobs, runs discovery again, and re-registers as a new worker with a new ID.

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
  - Reply: `STATUS <job_id> <state> <worker_id> <user> <cur_ram> <peak_ram> <ram_limit> <page_faults> <cpu_time> [<fail_reason>]`
    - `<worker_id>`: `-1` if unassigned, displayed as `None`.
    - `<cur_ram>`: `int`, current resident memory in MB (shown while `RUNNING`).
    - `<peak_ram>`: `int`, peak resident memory in MB (shown once finished).
    - `<ram_limit>`: `int`, requested RAM limit in MB.
    - `<page_faults>`: `long`, total page faults.
    - `<cpu_time>`: `double`, total CPU time in seconds.
    - `<fail_reason>`: present only when `<state>` is `FAILED` or `FAILED_PERMANENT`; occupies the rest of the line and may contain spaces.
  - Error: `ERROR Job <job_id> not found`

- Logs:
  - Request: `LOGS <job_id>`
  - Reply: `LOGS <job_id> <nbytes>` followed immediately by `<nbytes>` raw bytes (no raw bytes if `nbytes == 0`)
  - Error: `ERROR Job <job_id> not found`

- Cancel Job:
  - Request: `CANCEL <job_id>`
  - Reply: `CANCELLED <job_id>`
  - Error: `ERROR Job <job_id> not found` or `ERROR Job <job_id> cannot be cancelled (state: <state>)`

- Follow Logs:
  - Request: `FOLLOW <job_id>` (also accepts `LOGS <job_id> -f`)
  - Reply: `FOLLOW <job_id> <nbytes>` followed immediately by `<nbytes>` raw bytes of buffered output so far (skip raw bytes if `nbytes == 0`).
    - If the job is already finished (`COMPLETED`, `FAILED`, `CANCELLED`, `FAILED_PERMANENT`), `LOG_END <job_id> <state>` is sent immediately after.
  - Error: `ERROR Job <job_id> not found`

- Unfollow Logs (on Ctrl+C):
  - Request: `UNFOLLOW <job_id>` (no reply; client returns to prompt immediately and ignores any in-flight `LOG_CHUNK`/`LOG_END` for unfollowed jobs)

## Scheduler to Client (Async)

- Event:
  - `EVENT <message>`
  - Client prints `[Event] <message>` immediately, even while idle at `client>` or waiting for a reply.
  - Heartbeat, fault-tolerance, and cancellation events sent to affected job owners:
    - `EVENT WARNING: Worker <id> SUSPECTED (missed heartbeat).`
    - `EVENT WARNING: Worker <id> DEAD.`
    - `EVENT Job <job_id> (attempt <n>) moved back to QUEUED.`
    - `EVENT Job <job_id> (attempt <n>) RUNNING on Worker <id>.` (for retries where `<n> > 1`)
    - `EVENT Job <job_id> FAILED_PERMANENT (exceeded 3 retry attempts).`
    - `EVENT Job <job_id> <old_state> -> CANCELLED (requested by <username>).`

- Streaming Log Frames:
  - `LOG_CHUNK <job_id> <nbytes>` followed immediately by `<nbytes>` raw bytes (never interleaved with `EVENT` or command replies).
  - `LOG_END <job_id> <state>` sent when a followed job reaches a terminal state (`COMPLETED`, `FAILED`, `CANCELLED`, `FAILED_PERMANENT`), telling the client to print the finish footer and return to the prompt.

## Scheduler to Worker

- Dispatch Job:
  - `JOB <job_id> <bin_path> <cores> <ram> <time> <gpu> <username> <file_size>`
  - Followed immediately by `<file_size>` raw bytes sent in chunks via `send_bytes()`.
  - If `<file_size>` is `0` (e.g., bare PATH command like `ls`), no raw bytes follow and the worker runs `<bin_path>` directly via `execvp()`.

- Cancel Job:
  - `CANCEL <job_id>`
  - Worker kills the job with `SIGKILL`, reaps it with `waitpid()`, and cleans up `/tmp/osn_job_<job_id>`.

## Worker to Scheduler

- Heartbeat (sent every 2 seconds):
  - `HEARTBEAT <cpu_load> <running_jobs> <job_id1> <cur_ram1> <page_fault1> <cpu_time1> ...`
  - `<cpu_load>`: floating-point CPU utilization in `[0.0, 100.0]` (e.g. `getloadavg()` / cores * 100, capped at 100).
  - `<running_jobs>`: integer count of currently running jobs on the worker.
  - For each running job send `<job_id>` (`int`), `<cur_ram>` (`int`, MB), `<page_fault>` (`long`), and `<cpu_time>` (`double`, seconds).
  - Timeout behavior on scheduler:
    - 1 missed heartbeat (~2s; 2.5s with grace) -> `SUSPECTED` (no new jobs assigned).
    - Receiving a `HEARTBEAT` while `SUSPECTED` -> returns to `ALIVE`.
    - 3 consecutive missed heartbeats (~6s; 6.5s with grace) or unexpected TCP disconnect -> `DEAD` (scheduler shuts down the socket and rescues `RUNNING` jobs up to 3 total attempts, or marks them `FAILED_PERMANENT`).

- Output Chunk (sent roughly every 500 ms while running, plus final flush before `DONE`/`FAIL`):
  - `OUTPUT <job_id> <nbytes>`
  - Followed immediately by `<nbytes>` raw bytes via `send_bytes()`.

- Job Completed (exit code 0):
  - `DONE <job_id> <peak_ram>`
  - `<peak_ram>`: `int`, peak resident memory in MB (e.g. from `wait4()` `rusage.ru_maxrss`; note `ru_maxrss` is KB on Linux and bytes on macOS).

- Job Failed (non-zero exit, signal, timeout, memory limit, etc.):
  - `FAIL <job_id> <exit_code> <peak_ram> <reason>`
  - `<exit_code>`: process exit code (or `-1` if killed by signal/timeout/memory limit).
  - `<peak_ram>`: `int`, peak resident memory in MB.
  - `<reason>`: human-readable crash diagnosis occupying the rest of the line (may contain spaces).

- Drain:
  - `DRAIN`
  - Scheduler marks the worker `DRAINING` and stops assigning it new jobs. Worker finishes its active jobs, flushes output and `DONE`/`FAIL`, then disconnects cleanly.