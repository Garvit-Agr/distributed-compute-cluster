#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protocol.h"
#include "job.h"
#include "client_ops.h"

volatile int logs_job; // job id of the latest logs request, the reply does not carry it but the footer needs it, -1 after ctrl+c

// job_state_t values in order, so the number in a status reply becomes a name
static const char *state_name[]={"WAITING", "QUEUED", "RUNNING", "COMPLETED", "FAILED", "CANCELLED", "LOST", "FAILED_PERMANENT"};

// prints one packet the way the spec shows it, login acks print nothing
static void show_packet(struct msg_header *hdr, void *payload) {
    if (hdr->type==MSG_JOB_SUBMIT_ACK && hdr->payload_len>=sizeof(struct submit_ack_payload)) {
        struct submit_ack_payload *p=payload;
        if (p->status==QUEUE_FULL) printf("[Client] Queue is full, job not submitted.\n");
        else {
            printf("[Client] Job submitted.\n");
            printf("[Client] Job ID assigned: %d\n", p->job_id);
        }
    }
    else if (hdr->type==MSG_STATUS_RESP && hdr->payload_len>=sizeof(struct status_resp_payload)) {
        struct status_resp_payload *p=payload;
        if (!p->found) printf("[Client] Job %d not found.\n", p->job_id);
        else {
            const char *sn=(unsigned)p->state<sizeof(state_name)/sizeof(state_name[0]) ? state_name[p->state] : "UNKNOWN";
            printf("[Job %d] Status: %s\n", p->job_id, sn);
            printf("[Job %d] User: %s\n", p->job_id, p->owner);
            if (p->assigned_worker_id>0) printf("[Job %d] Assigned to: Worker %d\n", p->job_id, p->assigned_worker_id);
            else printf("[Job %d] Assigned to: None\n", p->job_id);
            if (p->state==JOB_COMPLETED || p->state==JOB_FAILED) printf("[Job %d] Exit code: %d\n", p->job_id, p->exit_code);
        }
    }
    else if (hdr->type==MSG_NODES_RESP || hdr->type==MSG_EVENT_PUSH) {
        if (payload) { // the scheduler's text already ends with a newline, add one only if it forgot
            char *text=payload;
            size_t n=strlen(text);
            printf("%s%s", text, (n>0 && text[n-1]=='\n') ? "" : "\n");
        }
    }
    else if (hdr->type==MSG_LOGS_RESP && hdr->payload_len>=sizeof(struct logs_resp_payload)) {
        struct logs_resp_payload *p=payload;
        int n=hdr->payload_len-sizeof(*p); // the raw log bytes come right after the struct
        if (n>0) printf("%.*s", n, (char *)payload+sizeof(*p)); // %.*s takes the length first, then the bytes
        if (p->is_eof) printf("-- Job %d finished --\n", logs_job);
    }
}

// reads every packet the scheduler sends till the connection drops
static void *listener_main(void *arg) {
    int fd=*(int *)arg;
    free(arg); // the starter malloc'd it just for us, the value is copied out so free it now

    sigset_t block; // ctrl+c should interrupt main's fgets, not this thread's recv
    sigemptyset(&block);
    sigaddset(&block, SIGINT);
    pthread_sigmask(SIG_BLOCK, &block, NULL);

    while (1) {
        struct msg_header hdr;
        void *payload=NULL;
        if (recv_packet(fd, &hdr, &payload)<0) {
            printf("\n[Client] Scheduler disconnected.\n");
            break;
        }
        if (hdr.type==MSG_LOGS_RESP && logs_job==-1) { // ctrl+c stopped the follow, drop the rest of the stream quietly
            free(payload);
            continue;
        }
        printf("\r\033[K"); // \r goes to column 0 and \033[K clears the line, so this does not land on a half typed command
        show_packet(&hdr, payload);
        printf("client> ");
        fflush(stdout);
        free(payload); // recv_packet malloc'd it, free(NULL) is fine when there was no payload
    }
    return NULL;
}

// starts the reader thread, it lives as long as the connection does
void start_event_listener_thread(int server_fd) {
    int *fdp=malloc(sizeof(int)); // server_fd dies when we return, so the thread gets its own copy
    if (!fdp) die("malloc failed");
    *fdp=server_fd;

    pthread_t tid;
    if (pthread_create(&tid, NULL, listener_main, fdp)) die("pthread_create failed");
    pthread_detach(tid); // nobody joins it, detach lets the os clean up when it ends
}
