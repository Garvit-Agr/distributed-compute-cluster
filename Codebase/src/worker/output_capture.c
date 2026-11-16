#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "protocol.h"
#include "worker_ops.h"

#define CHUNK_SIZE 4096 // most raw bytes we put in one MSG_LOG_CHUNK
#define POLL_SLICE_US 50000 // 10 of these make the 500 ms wait, so a stop is noticed within 50 ms

// one running streamer, it sits in the list from start till stop
struct streamer {
    int job_id;
    int scheduler_fd;
    char *path; // our own copy of the log file path
    volatile int keep_running; // stop sets it to 0 and the thread sees it
    pthread_t tid;
    struct streamer *next;
};

static struct streamer *streamers; // every running streamer, stop looks its job up here
static pthread_mutex_t streamers_lock=PTHREAD_MUTEX_INITIALIZER; // jobs can start and stop at the same time

// sends everything the job wrote since *offset, if a send fails the offset stays and the same bytes go next round
static void send_new_bytes(struct streamer *s, FILE **fp, long *offset) {
    if (!*fp) {
        *fp=fopen(s->path, "rb"); // "rb" = read only, the job may not have created the file yet
        if (!*fp) return;
    }
    fseek(*fp, *offset, SEEK_SET); // seeking also clears the eof flag, so bytes written after the last eof get read

    while (1) {
        char buf[sizeof(struct log_chunk_payload)+CHUNK_SIZE];
        size_t n=fread(buf+sizeof(struct log_chunk_payload), 1, CHUNK_SIZE, *fp); // raw bytes go right after the struct
        if (n==0) break;
        struct log_chunk_payload lc;
        lc.job_id=s->job_id;
        lc.len=n;
        memcpy(buf, &lc, sizeof(lc)); // memcpy instead of a cast, buf is not guaranteed to be aligned for ints
        if (send_packet(s->scheduler_fd, MSG_LOG_CHUNK, buf, sizeof(lc)+n)<0) break;
        *offset+=n;
    }
}

// polls the log file till stop says so, then reads once more so nothing written at the very end is lost
static void *streamer_main(void *arg) {
    struct streamer *s=arg;
    FILE *fp=NULL;
    long offset=0; // how much of the file is already sent

    while (s->keep_running) {
        send_new_bytes(s, &fp, &offset);
        for (int i=0; i<10 && s->keep_running; i++) usleep(POLL_SLICE_US); // ~500 ms, in slices so a stop does not wait the whole time
    }
    send_new_bytes(s, &fp, &offset); // the final flush
    if (fp) fclose(fp);
    return NULL;
}

// starts a thread that streams the job's log file to the scheduler, 0 ok, -1 failed
int start_log_streamer(int job_id, int scheduler_fd, const char *log_file_path) {
    struct streamer *s=calloc(1, sizeof(*s));
    if (!s) return -1;
    s->job_id=job_id;
    s->scheduler_fd=scheduler_fd;
    s->path=strdup(log_file_path);
    s->keep_running=1;
    if (!s->path || pthread_create(&s->tid, NULL, streamer_main, s)) {
        free(s->path);
        free(s);
        return -1;
    }

    pthread_mutex_lock(&streamers_lock);
    s->next=streamers;
    streamers=s;
    pthread_mutex_unlock(&streamers_lock);
    return 0;
}

// stops the job's streamer and waits for its final flush, call it before the job directory is deleted
void stop_and_flush_log_streamer(int job_id, int scheduler_fd, const char *log_file_path) {
    (void)scheduler_fd; // the streamer kept its own copies of these two
    (void)log_file_path;

    pthread_mutex_lock(&streamers_lock);
    struct streamer **pp=&streamers; // pp points at the link that points to the node, so unlinking needs no prev
    while (*pp && (*pp)->job_id!=job_id) pp=&(*pp)->next;
    struct streamer *s=*pp;
    if (s) *pp=s->next;
    pthread_mutex_unlock(&streamers_lock);
    if (!s) return; // no streamer for this job

    s->keep_running=0;
    pthread_join(s->tid, NULL); // blocks till the thread has done the final flush
    free(s->path);
    free(s);
}
