Common utility functions in `utils.h`

## Messages:

Keep updating this list and follow it

*For connecting*:
Worker to Scheduler: `WORKER CON`
Client to Scheduler: `CLIENT CON`
Scheduler replies with: `SCHEDULER <ip> <port>`

*All client messages*: `CLIENT <action> <data>`
*All worker messages*: `WORKER <id> <action> <data>`

*First client message*: `CLIENT USER <username>`
*First worker message*: `WORKER SETUP <cores> <ram> <gpu>` -> Scheduler returns `SCHEDULER <id>` which is the id of this worker