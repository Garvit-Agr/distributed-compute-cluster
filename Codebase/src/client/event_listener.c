#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>

#include "protocol.h"
#include "client_ops.h"

// reads every packet the scheduler sends till the connection drops
static void *listener_main(void *arg) {
    int fd=*(int *)arg;
    free(arg); // the starter malloc'd it just for us, the value is copied out so free it now

    while (1) {
        struct msg_header hdr;
        void *payload=NULL;
        if (recv_packet(fd, &hdr, &payload)<0) {
            printf("\n[Client] Scheduler disconnected.\n");
            break;
        }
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
