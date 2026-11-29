Common utility functions in `utils.h`

## Messages:

Keep updating this list and follow it

*For connecting*:
Worker to Scheduler: `WORKER CON`
Client to Scheduler: `CLIENT CON`
Scheduler replies with: `SCHEDULER <ip> <port>`

*All client messages*: `CLIENT <action> <data>`
*All worker messages*: `WORKER <id> <action> <data>`

*First client message*: `CLIENT USER <username>` -> Scheduler returns `SCHEDULER LOGIN`
*First worker message*: `WORKER SETUP <cores> <ram> <gpu>` -> Scheduler returns `SCHEDULER <id>` which is the id of this worker

Both client, worker send 1 message, then wait for scheduler's reply before sending another message

### Client to Scheduler:

Submit: `SUBMIT <binary> <cores> <ram> <time> <prio> <gpu>` -> Scheduler return `JOB <id>` where id is the assigned job id.

### Worker to Scheduler

### Scheduler to Worker

Sending job: `JOB <job_id> <bin> <cores> <ram> <time> <gpu> <username>` -> worker replies with `ACCEPT <job_id>`  