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

// timestamped [HH:MM:SS] [TAG] logger
void log_line(const char *tag, const char *fmt, ...);

#endif
