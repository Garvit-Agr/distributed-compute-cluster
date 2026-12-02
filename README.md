# Distributed Compute Cluster

OSN course project (Monsoon 2026): a scheduler, workers and clients in C over plain TCP/UDP sockets.

Team PrimeTeam: Parv Jain,Pranay Mehtta,Garvit Agrawal

## Build

```bash
make scheduler   # builds ./scheduler
make clean
```

Plain `gcc` with `-Wall -Wextra -std=gnu11 -pthread`. No libraries beyond libc and pthreads.

## scheduler

### Run

```bash
./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
```

The discovery port defaults to 9999.

### Design

The scheduler uses one thread per connection. A worker or client connects, gets its own thread, and that thread reads packets until the socket closes.

Two more threads run in the background. A tick thread runs a scheduling pass every second. A heartbeat monitor checks worker heartbeats every second.

| File | What it does |
|---|---|
| `main.c` | argument parsing, listen socket, per-connection thread, worker message handlers |
| `queue.c` | bounded job queue (1024) and the global job table |
| `scheduler_pass.c` | the 4-step pass, aging, preemption, fair share, sending a job to a worker |
| `worker_table.c` | worker registry, heartbeat monitor, worker choice, per-worker send lock |
| `job_rescue.c` | requeues or gives up on jobs whose worker died |
| `log_buffer.c` | 64 KB ring buffer of output per job |
| `include/protocol.h`, `common.h` | packet types, payloads and shared constants |

Shared state sits behind mutexes. The job table has `job_table_lock` and the worker table has its own lock. Only one pass runs at a time (`pthread_mutex_trylock` on `pass_lock`), so a job can never get two workers.

A submit never blocks. When the queue is full the client gets `QUEUE_FULL`. Jobs that the scheduler puts back itself, after a worker dies for example, skip that limit and are never dropped.

### Scheduling

FIFO tries jobs strictly in submission order. If the oldest job doesn't fit anywhere, the pass stops there.

PRIORITY sorts by effective priority, then by age. Every 10 s in the queue improves a job's priority by 1, down to 1. If a job doesn't fit, the pass moves on to the next one.

When more than one worker has room, the less busy one wins:

1. an idle worker beats a busy one
2. a worker that already has the binary cached
3. lower CPU load
4. fewer running jobs

Every choice is logged, for example `Job 5 -> Worker 1002 (chosen over 1001: CPU 8% vs 61%)`.

### Preemption and fair share

A priority 1 job that finds no worker can preempt. The pass picks one worker and kills just enough `-preemptible` jobs there to make room, lowest priority and newest first. Victims go back to QUEUED without losing an attempt. Priority 1 jobs are never chosen as victims.

Fair share stops one user from taking the whole cluster. A user already holding more than half the cores is skipped while another user has a job waiting. That skip is remembered per job.

### Heartbeats and fault tolerance

Workers send a heartbeat every 2 s. One missed heartbeat makes a worker SUSPECTED, and three in a row (about 6 s) make it DEAD. A heartbeat from a SUSPECTED worker brings it straight back to ALIVE. Only ALIVE workers get new jobs.

When a worker dies, each of its running jobs goes RUNNING -> LOST -> QUEUED and is sent elsewhere. After 3 attempts a job becomes FAILED_PERMANENT and its owner is told.

### Changed defaults

None. Discovery port 9999, heartbeat every 2 s, DEAD after 3 misses, aging every 10 s, queue of 1024, 3 attempts, 64 KB of output per job.

### Assumptions

- A `-preemptible` job that is priority 1 is never killed for another priority 1 job.
- Total cores for fair share count every worker that isn't DEAD.

### Known bugs

- Once in 13 test runs, a PRIORITY run stopped logging new submits and marked a healthy worker DEAD. We couldn't reproduce it, and ThreadSanitizer found no lock-order problem.

<!-- before submitting: list here any of these that are not fixed yet: "Job <B> aged" log line, killed worker going SUSPECTED before DEAD -->

### Extras (beyond the spec)

- Priority 1 jobs are never preemption victims.
- `status` shows `Attempts: N`, the retry count.
- An idle worker and a worker with the binary cached are preferred before CPU load.
