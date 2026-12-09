#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

#include "protocol.h"
#include "job.h"
#include "client_ops.h"

volatile int logs_job; // job id of the latest logs request, -1 after ctrl+c
volatile int logs_mid;
struct pending_ids migrate_pending;
static pthread_mutex_t pending_lock=PTHREAD_MUTEX_INITIALIZER; // main pushes, the listener pops

// if 32 are already waiting the oldest gets overwritten, that many unanswered requests never happens
void pending_push(struct pending_ids *q, int id) {
    pthread_mutex_lock(&pending_lock);
    q->ids[(q->head+q->count)%32]=id;
    if (q->count<32) q->count++;
    else q->head=(q->head+1)%32;
    pthread_mutex_unlock(&pending_lock);
}

int pending_pop(struct pending_ids *q) {
    int id=0;
    pthread_mutex_lock(&pending_lock);
    if (q->count>0) {
        id=q->ids[q->head];
        q->head=(q->head+1)%32;
        q->count--;
    }
    pthread_mutex_unlock(&pending_lock);
    return id;
}

void pending_undo(struct pending_ids *q) {
    pthread_mutex_lock(&pending_lock);
    if (q->count>0) q->count--;
    pthread_mutex_unlock(&pending_lock);
}

void pending_clear(struct pending_ids *q) {
    pthread_mutex_lock(&pending_lock);
    q->head=q->count=0;
    pthread_mutex_unlock(&pending_lock);
}

// prints one packet in the user-facing format, login acks print nothing
static void show_packet(struct msg_header *hdr, void *payload) {
    if (hdr->type==MSG_JOB_SUBMIT_ACK && hdr->payload_len>=sizeof(struct submit_ack_payload)) {
        struct submit_ack_payload *p=payload;
        if (p->status==QUEUE_FULL) printf("[Client] Queue is full, job not submitted.\n");
        else if (p->status==DEP_NOT_FOUND) printf("[Client] Submit rejected: a dependency job or group does not exist.\n");
        else if (p->status==-1) printf("[Client] Cron table is full (%d templates), job not submitted.\n", MAX_CRON_TEMPLATES);
        else if (p->status!=0) printf("[Client] Job not submitted (error %d).\n", p->status);
        else if (p->cron_id>0) { // -every gives a template,its copies show up as events
            printf("[Client] Recurring job registered.\n");
            printf("[Client] Template ID assigned: %d\n", p->cron_id);
        }
        else {
            if (p->waiting_on>0) printf("[Client] Job submitted (WAITING on Job %d).\n", p->waiting_on);
            else printf("[Client] Job submitted.\n");
            printf("[Client] Job ID assigned: %d\n", p->job_id);
        }
    }
    else if (hdr->type==MSG_STATUS_RESP && hdr->payload_len>=sizeof(struct status_resp_payload)) print_status_reply(payload);
    else if (hdr->type==MSG_CANCEL_RESP && hdr->payload_len>=sizeof(struct cancel_resp_payload)) {
        struct cancel_resp_payload *p=payload;
        printf("[Client] %.*s\n", (int)sizeof(p->message), p->message); // the scheduler's own text, like "Job 9 does not exist"
    }
    else if (hdr->type==MSG_CRON_LIST_RESP && hdr->payload_len>=sizeof(struct cron_list_resp_payload)) print_cron_table(payload);
    else if (hdr->type==MSG_CRON_CANCEL_RESP && hdr->payload_len>=sizeof(struct cron_cancel_resp_payload)) {
        struct cron_cancel_resp_payload *p=payload;
        printf("[Client] %.*s\n", (int)sizeof(p->message), p->message); // "Cron 1 cancelled" or why it wasn't
    }
    else if (hdr->type==MSG_MIGRATE_RESP && hdr->payload_len>=sizeof(struct migrate_resp_payload)) print_migrate_reply(payload, pending_pop(&migrate_pending)); // every migrate gets exactly one reply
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
        if (n>0) logs_mid=((char *)payload)[hdr->payload_len-1]=='\n' ? 1 : 2;
        if (p->is_eof!=0 && logs_mid==2) printf("\n"); // the output didn't end its last line
        if (p->is_eof>0) printf("-- Job %d finished --\n", p->is_eof); // job we followed ended, -1 means a plain logs reply is done
    }
}

// what the listener needs to reconnect, malloc'd by the starter and kept for as long as the client runs
struct listener_ctx {
    volatile int *fd_ptr; // main's socket variable, we swap in the new fd after a reconnect
    char username[64];
    int discovery_port;
    char fallback_ip[64]; // the <ip> <port> from the command line, "" and 0 if none were given
    int fallback_port;
};

// finds the scheduler again, connects and logs in again, keeps trying till it works
static void reconnect_to_scheduler(struct listener_ctx *ctx) {
    printf("\r\033[K[Client] Scheduler disconnected. Attempting to reconnect...\n");
    close(*ctx->fd_ptr); // the old socket is dead, give the fd back
    logs_mid=0;
    pending_clear(&migrate_pending); // replies to the old connection's requests are never coming

    int said_fallback=0;
    while (1) {
        char ip[64];
        int port;
        if (udp_discover_scheduler(ctx->discovery_port, ip, &port)<0) {
            if (!ctx->fallback_ip[0] || ctx->fallback_port<=0) { // nothing else to try, wait so we don't spam the network
                sleep(2);
                continue;
            }
            // same as startup, the command line address once discovery gets no answer
            if (!said_fallback) printf("[Client] No discovery reply, using fallback %s:%d\n", ctx->fallback_ip, ctx->fallback_port);
            said_fallback=1; // print it once, not every retry
            snprintf(ip, sizeof(ip), "%s", ctx->fallback_ip);
            port=ctx->fallback_port;
        }

        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family=AF_INET;
        addr.sin_port=htons(port);
        struct login_payload lp;
        memset(&lp, 0, sizeof(lp));
        strncpy(lp.username, ctx->username, sizeof(lp.username)-1); // memset left a 0 at the end already

        int nfd=socket(AF_INET, SOCK_STREAM, 0);
        // && stops at the first failure, so connect only runs with a good socket and ip, login only after connect
        if (nfd>=0 && inet_pton(AF_INET, ip, &addr.sin_addr)==1 && connect(nfd, (struct sockaddr *)&addr, sizeof(addr))==0 && send_packet(nfd, MSG_CLIENT_LOGIN, &lp, sizeof(lp))>=0) {
            *ctx->fd_ptr=nfd; // main picks this up the next time it sends something
            break;
        }
        if (nfd>=0) close(nfd);
        sleep(2);
    }
    printf("[Client] Reconnected to Scheduler.\nclient> ");
    fflush(stdout);
}

// reads every packet the scheduler sends, reconnects whenever the connection drops
static void *listener_main(void *arg) {
    struct listener_ctx *ctx=arg;

    sigset_t block; // ctrl+c should interrupt main's fgets, not this thread's recv
    sigemptyset(&block);
    sigaddset(&block, SIGINT);
    pthread_sigmask(SIG_BLOCK, &block, NULL);

    while (1) {
        struct msg_header hdr;
        void *payload=NULL;
        if (recv_packet(*ctx->fd_ptr, &hdr, &payload)<0) {
            reconnect_to_scheduler(ctx);
            continue;
        }
        if (hdr.type==MSG_LOGS_RESP && logs_job==-1) { // ctrl+c stopped the follow, drop the rest of the stream quietly
            free(payload);
            continue;
        }
        int chunk=hdr.type==MSG_LOGS_RESP && payload && ((struct logs_resp_payload *)payload)->is_eof==0; // more output is coming
        if (logs_mid==0) printf("\r\033[K"); // \r goes to column 0 and \033[K clears the line, so this does not land on a half typed command
        else if (logs_mid==2 && hdr.type!=MSG_LOGS_RESP) printf("\n"); // an event in the middle of a log line gets its own line
        show_packet(&hdr, payload);
        if (!chunk) {
            printf("client> ");
            logs_mid=0;
        }
        else if (logs_mid==0) logs_mid=1; // following, but nothing printed yet
        fflush(stdout);
        free(payload); // recv_packet malloc'd it, free(NULL) is fine when there was no payload
    }
    return NULL;
}

// starts the reader thread, it lives as long as the client does
void start_event_listener_thread(volatile int *fd_ptr, const char *username, int discovery_port, const char *fallback_ip, int fallback_port) {
    struct listener_ctx *ctx=calloc(1, sizeof(*ctx)); // our arguments die when we return, so the thread gets its own copy, calloc zeroes it
    if (!ctx) die("malloc failed");
    ctx->fd_ptr=fd_ptr;
    strncpy(ctx->username, username, sizeof(ctx->username)-1);
    ctx->discovery_port=discovery_port;
    if (fallback_ip) snprintf(ctx->fallback_ip, sizeof(ctx->fallback_ip), "%s", fallback_ip); // calloc left it "" otherwise
    ctx->fallback_port=fallback_port;

    pthread_t tid;
    if (pthread_create(&tid, NULL, listener_main, ctx)) die("pthread_create failed");
    pthread_detach(tid); // nobody joins it, detach lets the os clean up when it ends
}
