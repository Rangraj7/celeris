# Celeris

Celeris is a distributed job scheduler for Linux, written in C11. Submit jobs from the command line, stream their output and move checkpointed jobs between workers.

## Architecture

![Celeris System Architecture](docs/celeris-architecture.svg)

The scheduler matches each job’s resource requests to an available worker. During migration, the job keeps its ID while a new process resumes on another worker. The program must save and reload its own state.

## Quick start

You’ll need GCC and GNU Make. Run each block in a separate terminal from the project root.

**Scheduler**

```sh
make -j4
./build/scheduler 43150 FIFO
```

**Worker**

```sh
./build/worker 127.0.0.1 43150 -cores 2 -ram 512
```

**Client**

```sh
./build/client 127.0.0.1 43150 -user demo
```

At the client prompt, check that the worker is online and submit a job.

```text
nodes
submit uname -cores 1 -ram 64 -time 10 -prio 1
```

Once the job finishes, run `logs 1` to see `Linux`. Replace `1` with the job ID returned by `submit`.

Workers execute programs directly on the host. Run Celeris only in a trusted environment.

## Contributors

[Sanyam](src/client/) · Client  
[Sumanyu](src/scheduler/) · Scheduler  
[Rangraj](src/worker/) · Worker runtime
