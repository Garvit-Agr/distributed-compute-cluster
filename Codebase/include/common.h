#ifndef COMMON_H
#define COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <time.h>

// UDP port for scheduler discovery
#define DEFAULT_DISCOVERY_PORT 9999

// bounded job queue capacity
#define MAX_QUEUE_SIZE 1024

// attempts before FAILED_PERMANENT
#define MAX_RETRIES 3

// seconds between worker heartbeats
#define HEARTBEAT_INTERVAL_SEC 2

// missed heartbeats in a row before a worker is DEAD
#define MAX_MISSED_HEARTBEATS 3

// seconds queued per priority boost
#define AGING_INTERVAL_SEC 10

// output kept per job (64 KB)
#define LOG_BUFFER_SIZE 65536

// queue_push() and submit ack status when the queue is full
#define QUEUE_FULL -2

// hex hash + '\0',moved here from worker_info.h
#define SHA_HEX_LEN 65

// most binaries one worker reports,moved here from worker_info.h
#define MAX_CACHED_BINARIES 64

// worker cache limit in MB,OSN_CACHE_SIZE_MB can change it
#define DEFAULT_CACHE_SIZE_MB 512

// job ids and g<id> groups in one -depends-on
#define MAX_SUBMIT_DEPS 16
#define MAX_SUBMIT_GROUPS 16

// most cron templates at once
#define MAX_CRON_TEMPLATES 64

// submit ack status when a dependency job or group doesn't exist
#define DEP_NOT_FOUND -3
#define BINARY_UNREADABLE -4 // submit path is missing, unreadable, or not a nonempty file

// checkpoints and migration
#define CHECKPOINT_POLL_MS 500 // worker checks the state file this often
#define MIGRATE_GRACE_SEC 2 // SIGTERM,then SIGKILL this many seconds later
#define MAX_CHECKPOINT_BYTES (256*1024) // biggest checkpoint we accept

// timestamped [HH:MM:SS] [TAG] logger
void log_line(const char *tag, const char *fmt, ...);

#endif
