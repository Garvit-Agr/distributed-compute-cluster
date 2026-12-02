# Distributed Compute Cluster

OSN course project (Monsoon 2026): a scheduler, workers and clients in C over plain TCP/UDP sockets.

Team PrimeTeam: Garvit Agrawal, Pranay Mehtta, Parv Jain

## Build

```bash
make         # builds ./scheduler, ./worker and ./client
make clean
```

Plain `gcc` with `-Wall -Wextra -std=gnu11 -pthread`. No libraries beyond libc and pthreads. SHA-256 is our own code, so there's no OpenSSL either.

### Quick start

```bash
./scheduler 8080 PRIORITY
sudo ./worker -cores 4 -ram 2048
./client -user alice
client> submit ./a.out -cores 1 -ram 100 -time 10 -prio 2
```

## Networking

### Packets

Every TCP message starts with a 12-byte header: magic `0x50475054` ("PGPT"), type and payload length. All three are in network byte order, and the payload follows as is. `send_packet` and `recv_packet` in `src/common/net_utils.c` loop until every byte is sent or read.

Each socket has its own send lock, so two threads never mix bytes on one socket. A stuck socket doesn't block sends on the others.

### Discovery

Workers and clients broadcast a UDP ping on the discovery port. It's the same 12-byte header with type `MSG_DISCOVER_REQ`. The scheduler replies with its TCP port, and the IP comes from the reply's source address.

Each try waits 2 s, with up to 3 tries. If nothing answers, the IP and port from the command line are used, and the program says so. The discovery socket uses `SO_REUSEADDR`/`SO_REUSEPORT`.

### Message verbs

All of them are in `include/protocol.h`.

| Group | Types |
|---|---|
| discovery | `DISCOVER_REQ`, `DISCOVER_RESP` |
| login | `WORKER_REGISTER`, `WORKER_REG_ACK`, `CLIENT_LOGIN`, `CLIENT_LOGIN_ACK` |
| jobs | `JOB_SUBMIT`, `JOB_SUBMIT_ACK`, `JOB_ASSIGN`, `LOG_CHUNK`, `JOB_COMPLETE`, `EVENT_PUSH` |
| queries | `NODES_REQ/RESP`, `STATUS_REQ/RESP`, `LOGS_REQ/RESP` |
| worker control | `HEARTBEAT`, `CANCEL`, `CANCEL_RESP`, `DRAIN`, `PREEMPT_KILL` |
| cache | `CACHE_HIT`, `CACHE_REPORT`, `CACHE_EVICT_NOTIFY` |
| cron | `CRON_LIST`, `CRON_LIST_RESP`, `CRON_CANCEL`, `CRON_CANCEL_RESP` |
| migration | `MIGRATE`, `MIGRATE_RESP`, `CHECKPOINT`, `CHECKPOINT_RESTORE` |

## scheduler

### Run

```bash
./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
```

The discovery port defaults to 9999.

### Design

The scheduler uses one thread per connection. A worker or client connects, gets its own thread, and that thread reads packets until the socket closes.

Two more threads run in the background. A tick thread runs a scheduling pass every second. A heartbeat monitor checks worker heartbeats every second. The cron manager adds a third, which wakes every second.

| File | What it does |
|---|---|
| `main.c` | argument parsing, listen socket, per-connection thread, worker message handlers |
| `queue.c` | bounded job queue (1024) and the global job table |
| `scheduler_pass.c` | the 4-step pass, aging, preemption, fair share, sending a job to a worker |
| `worker_table.c` | worker registry, heartbeat monitor, worker choice, per-worker send lock |
| `job_rescue.c` | requeues or gives up on jobs whose worker died |
| `log_buffer.c` | 64 KB ring buffer of output per job |
| `cache_tracker.c` | which binaries each worker has cached |
| `client_requests.c` | login, status, logs, cancel, crons, cancel-cron, migrate, events |
| `dependency_mgr.c` | `-depends-on` and `-group`, WAITING jobs |
| `cron_manager.c` | `-every` templates |
| `checkpoint_store.c` | latest checkpoint of each job |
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

### Client requests and events

The scheduler remembers which user is logged in on each socket. Every `[Event]` line goes to every socket logged in as the job's owner, and to no one else.

`logs <id>` sends the saved output. With `-f`, the client is added as a follower and gets new output as it arrives, until the job ends.

`cancel` removes a QUEUED or WAITING job right away. For a RUNNING job, it sends a kill to the worker.

### Dependencies

`-depends-on 1,2,g3` takes job IDs and group IDs (`g3` means every job submitted with `-group 3`). A job with unfinished parents waits in WAITING. When its last parent completes, it moves to QUEUED.

If a parent fails or is cancelled, every waiting child is cancelled, then their children, all the way down. Events are collected under the lock and sent after it's released, so a slow client never holds up the job table.

### Cron jobs

`-every <sec>` stores a template instead of a job. A timer thread wakes every second and submits a normal copy of each template that's due. The binary is hashed again on every copy, in case the file changed.

`crons` lists every active template. `cancel-cron <id>` stops future copies, and copies already queued or running are left alone.

### Checkpoint store

The store keeps only the latest checkpoint of each job, in memory. When a migrated or rescued job starts on a new worker, the scheduler sends that checkpoint before the job itself. Once a job ends, the bytes are dropped but the number, size and age stay, so `status` can still show them.

### Changed defaults

None. Discovery port 9999, heartbeat every 2 s, DEAD after 3 misses, aging every 10 s, queue of 1024, 3 attempts, 64 KB of output per job.

### Assumptions

- A `-preemptible` job that is priority 1 is never killed for another priority 1 job.
- Total cores for fair share count every worker that isn't DEAD.
- `-every` can't be combined with `-depends-on`.
- Anyone can `cancel` any job. The owner gets an event saying who asked.

### Known bugs

- Once in 13 test runs, a PRIORITY run stopped logging new submits and marked a healthy worker DEAD. We couldn't reproduce it, and ThreadSanitizer found no lock-order problem.
- If a client exits (for example at the end of piped input) before reading its replies, the connection is reset and submits that weren't read yet can be lost.

<!-- before submitting: list here any of these that are not fixed yet: "Job <B> aged" log line, killed worker going SUSPECTED before DEAD -->

## worker

### Run

```bash
./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]
sudo ./worker -cores 4 -ram 2048     # with the sandbox's user switch
```

`-cores` and `-ram` must be at least 1. Values above what the machine has are clamped, with a warning. `-gpu` is just a counter.

Without `sudo` the worker prints a warning and runs jobs as the current user.

At the `worker>` prompt, `drain` (or Ctrl+C) stops new jobs, waits for running ones, then exits.

### Design

| File | What it does |
|---|---|
| `main.c` | registration, heartbeat thread, message loop, reconnect, drain |
| `process_exec.c` | fork/exec, the 100 ms watch loop, kills, job completion report |
| `sandbox.c` | the 5 isolation steps before `execvp` |
| `output_capture.c` | streams `output.log` to the scheduler every 500 ms |
| `telemetry.c` | CPU load, and live RAM, page faults and CPU time per job |
| `crash_diag.c` | turns a wait status into a plain-English reason |
| `cache.c` | LRU cache of binaries on disk |
| `checkpoint.c` | sends and restores checkpoint files |
| `src/common/logging.c` | the shared `log_line()` with `[HH:MM:SS]` timestamps |
| `src/common/sha256.c` | SHA-256 for binary hashes |

Each job gets its own thread. That thread forks the job and then watches it every 100 ms with `waitpid(WNOHANG)`.

### Running a job

In the child, before `execvp`:

1. `chdir` into `/tmp/osn_job_<id>`, with stdout and stderr going to `output.log` there
2. `setgid` then `setuid` to `nobody` (only under `sudo`)
3. `RLIMIT_CPU` set to `-time`
4. `RLIMIT_AS` from `-ram` (see changed defaults)
5. `RLIMIT_NPROC` set to 64

The job also gets its own process group and reads stdin from `/dev/null`. A kill goes to the whole group, so child processes of the job die too.

The watch loop kills a job for three reasons. It runs past `-time` on the wall clock, its resident memory goes over `-ram`, or the scheduler asks (cancel, preempt or migrate). The worker records why before it kills, so the report says "Wall-clock timeout exceeded (10s limit)" and not "signal 9".

A crash gets the same treatment, for example `Terminated by signal 11 (SIGSEGV - Segmentation Fault)` or `Exited with code 127 (command not found)`.

While the job runs, a streamer thread reads new bytes from `output.log` every 500 ms and sends them to the scheduler. It reads once more at the end, so nothing written in the last moment is lost.

### Telemetry

Each heartbeat carries the worker's CPU load and per-job numbers. CPU load is `getloadavg()` divided by cores, capped at 100. Per-job RAM, page faults and CPU time come from `/proc/<pid>/stat` and `/proc/<pid>/statm` on Linux, and `proc_pidinfo()` on macOS.

### Binary cache

Binaries are cached by SHA-256 in `cache/` (or `$OSN_CACHE_DIR`), up to 512 MB (or `$OSN_CACHE_SIZE_MB`). The oldest unused file is evicted first, and a binary in use by a running job is never evicted.

A file is copied to a temp name and then renamed, so a half-written copy never has the real name. The worker tells the scheduler about each eviction. If it was told it had a file that is gone, it says so and gets the whole file again.

### Checkpoints and migration

A job finds its folder in `$OSN_CHECKPOINT_DIR` and writes its state to a file called `state` there. The worker checks that file every 500 ms and sends it to the scheduler when it changes, up to 256 KB.

For a migrate, the worker sends SIGTERM, waits 2 s, then SIGKILL. It sends the last checkpoint before the completion report. On the new worker, the saved state is written back before the job starts.

### Disconnection handling

If the scheduler connection drops, the worker kills its running jobs, waits for their threads, runs discovery again and registers as a new worker with a new ID.

Jobs also die if the worker itself dies. They get `PR_SET_PDEATHSIG` on Linux.

### Changed defaults

- `RLIMIT_AS` is 2 x `-ram`, not exactly `-ram`. `RLIMIT_AS` counts the whole address space, so at exactly `-ram` a job's `malloc` starts failing at about 90% of the limit. The job is never really killed and only times out. With 2x, the resident-memory check kills it right at `-ram` with "Memory limit exceeded".
- The `RLIMIT_CPU` hard limit is 1 s above the soft one, so the kernel sends SIGXCPU before SIGKILL.

<!-- RLIMIT_AS 2x: team decision still open (2026-12-02). If we go back to 1x, delete the first bullet. -->

### Assumptions

- All jobs share the one `nobody` user, so `RLIMIT_NPROC` of 64 is shared across jobs on a worker.
- A job that wants checkpoints writes to `$OSN_CHECKPOINT_DIR/state`.

### Known bugs

None known.

## client

### Run

```bash
./client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]
```

Without `-user`, the client asks for a name: 1 to 31 letters, digits, `_`, `-` or `.`.

### Commands

| Command | What it does |
|---|---|
| `nodes` | every worker with state, free/total cores, RAM, GPUs and running jobs |
| `submit <binary> <flags>` | submits a job and prints its ID |
| `status <id>` | state, worker, exit code, live RAM, page faults, CPU time |
| `logs <id> [-f]` | output so far; `-f` keeps following until the job ends |
| `cancel <id>` | cancels a job |
| `migrate <id>` | moves a running job to another worker |
| `crons` | lists cron templates |
| `cancel-cron <id>` | stops a cron template |

Submit flags are `-cores`, `-ram`, `-time`, `-prio` (all required), plus `-gpu`, `-depends-on`, `-group`, `-preemptible` and `-every`.

A binary with a `/` in it (`./a.out`, `/bin/ls`) is read by the scheduler and sent to the worker. A bare name like `ls` is run from the worker's PATH.

### Design

| File | What it does |
|---|---|
| `main.c` | arguments, discovery, login, the `client>` prompt |
| `commands.c` | parses each command and sends the request, prints replies |
| `event_listener.c` | reader thread for every packet from the scheduler, reconnect |

A separate reader thread handles everything the scheduler sends. Events show up even while you're sitting at the prompt. The prompt is redrawn after each one.

Ctrl+C during `logs -f` stops following and brings the prompt back. It doesn't exit the client.

### Disconnection handling

If the connection drops, the reader thread runs discovery again, reconnects and sends the username again without asking. It keeps trying until it works.

### Changed defaults

None.

### Assumptions

- Two clients can log in with the same name. Both get that user's events.

### Known bugs

None known.

## Extras (beyond the spec)

- Priority 1 jobs are never preemption victims.
- `status` shows `Attempts: N`, the retry count.
- An idle worker and a worker with the binary cached are preferred before CPU load.
- The resident-memory kill runs on Linux too, not only macOS.
- Each job has its own process group and stdin from `/dev/null`.
- Jobs die with their worker (`PR_SET_PDEATHSIG`).
- The worker's scheduler socket is `FD_CLOEXEC`, so jobs can't inherit it.
- Checkpoints are capped at 256 KB.
- Our own SHA-256, no OpenSSL.
- `cancel-cron` only works for the template's owner.
- A job already being migrated or cancelled can't be migrated or cancelled again.
- The client redraws its prompt when an `[Event]` arrives.
