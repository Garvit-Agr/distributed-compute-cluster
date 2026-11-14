#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include "common.h"
#include "protocol.h"
#include "worker_ops.h"

// set once the scheduler gives us an id, used as the log tag
int worker_id = 0;
char worker_tag[32] = "WORKER";

// plain TCP connect to ip:port, returns the socket or -1
static int connect_to_scheduler(const char *ip, int port)
{
    struct sockaddr_in addr;
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1 ||
        connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

// send our capacity, wait for the ack and keep the id it carries
static int register_with_scheduler(int fd, int cores, int ram_mb, int gpus)
{
    struct worker_register_payload reg = { cores, ram_mb, gpus };
    struct msg_header hdr;
    void *payload = NULL;

    if (send_packet(fd, MSG_WORKER_REGISTER, &reg, sizeof(reg)) < 0)
        return -1;

    if (recv_packet(fd, &hdr, &payload) < 0)
        return -1;
    if (hdr.type != MSG_WORKER_REG_ACK || hdr.payload_len < sizeof(struct worker_reg_ack_payload)) {
        free(payload);
        return -1;
    }

    struct worker_reg_ack_payload *ack = payload;
    worker_id = ack->worker_id;
    snprintf(worker_tag, sizeof(worker_tag), "WORKER %d", worker_id);
    free(payload);
    return 0;
}

int main(int argc, char *argv[])
{
    int req_cores = 1;
    int req_ram = 1024;
    int req_gpu = 0;
    int discovery_port = DEFAULT_DISCOVERY_PORT;
    const char *fallback_ip = NULL;
    int fallback_port = 0;

    // flags take the next arg as their value, bare args are the fallback ip and port
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-cores") == 0 && i + 1 < argc) {
            req_cores = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-ram") == 0 && i + 1 < argc) {
            req_ram = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-gpu") == 0 && i + 1 < argc) {
            req_gpu = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-discovery-port") == 0 && i + 1 < argc) {
            discovery_port = atoi(argv[i + 1]);
            i++;
        } else if (argv[i][0] != '-') {
            if (fallback_ip == NULL)
                fallback_ip = argv[i];
            else if (fallback_port == 0)
                fallback_port = atoi(argv[i]);
        }
    }

    detect_and_clamp_resources(&req_cores, &req_ram);

    log_line("WORKER", "Booting with %d cores, %dMB RAM, %d GPU", req_cores, req_ram, req_gpu);

    // try UDP discovery first, the command line address is only a fallback
    char sched_ip[64];
    int sched_port = 0;

    log_line("WORKER", "Looking for scheduler via UDP discovery (port %d)...", discovery_port);
    if (udp_discover_scheduler(discovery_port, sched_ip, &sched_port) == 0) {
        log_line("WORKER", "Scheduler found at %s:%d.", sched_ip, sched_port);
    } else if (fallback_ip != NULL && fallback_port > 0) {
        snprintf(sched_ip, sizeof(sched_ip), "%s", fallback_ip);
        sched_port = fallback_port;
        log_line("WORKER", "No discovery reply, using fallback %s:%d", sched_ip, sched_port);
    } else {
        log_line("WORKER", "Error: no discovery reply and no fallback address given");
        return 1;
    }

    log_line("WORKER", "Connecting to scheduler at %s:%d...", sched_ip, sched_port);
    int sched_fd = connect_to_scheduler(sched_ip, sched_port);
    if (sched_fd < 0) {
        log_line("WORKER", "Error: could not connect to %s:%d", sched_ip, sched_port);
        return 1;
    }

    if (register_with_scheduler(sched_fd, req_cores, req_ram, req_gpu) < 0) {
        log_line("WORKER", "Error: registration failed");
        close(sched_fd);
        return 1;
    }

    log_line(worker_tag, "Registered successfully. ID: %d. Capacity: %d Cores, %dMB RAM, %d GPU.",
             worker_id, req_cores, req_ram, req_gpu);
    log_line(worker_tag, "Waiting for jobs...");

    // stay connected until the scheduler goes away, jobs get handled in later subphases
    struct msg_header hdr;
    void *payload = NULL;
    while (recv_packet(sched_fd, &hdr, &payload) == 0) {
        free(payload);
        payload = NULL;
    }

    log_line(worker_tag, "Connection to scheduler lost");
    close(sched_fd);
    return 0;
}
