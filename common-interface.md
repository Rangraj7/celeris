Common utility functions in `utils.h`

## Messages:

Keep updating this list and follow it

*For connecting*:
Worker to Scheduler: `WORKER CON\n`
Client to Scheduler: `CLIENT CON\n`
Scheduler replies with: `SCHEDULER <ip> <port>\n`

*All client messages*: `CLIENT <action> <data>\n`
*All worker messages*: `WORKER <id> <action> <data>\n`

*First client message*: `CLIENT USER <username>\n` -> Scheduler returns `SCHEDULER LOGIN\n`
*First worker message*: `WORKER SETUP <cores> <ram> <gpu>\n` -> Scheduler returns `SCHEDULER <id>\n` which is the id of this worker

Both client, worker send 1 message, then wait for scheduler's reply before sending another message

### Client to Scheduler:

Submit: `SUBMIT <binary> <cores> <ram> <time> <prio> <gpu>\n` -> Scheduler return `JOB <id>\n` where id is the assigned job id or `QUEUE_FULL` when queue is full.

Nodes: `NODES` -> Scheduler sends `WORKERS <no of workers>`, then sends each worker separately `<id> <status> <free_core> <cores> <free_ram> <ram> <free_gpu> <gpu> <jobs>`

### Worker to Scheduler

To send a job scheduler sends: `JOB <job_id> <bin_path> <cores> <ram> <time> <gpu> <username> <file_size>`. Then schedulers sends the file in MAX_MSG_LEN chunks until file_size.

### Scheduler to Worker

Sending job: `JOB <job_id> <bin> <cores> <ram> <time> <gpu> <username>\n`