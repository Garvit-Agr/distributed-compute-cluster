#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/time.h>

#include "protocol.h"

#define DISCOVER_TRIES 3 // pings before we give up
#define DISCOVER_WAIT_SEC 2 // how long each ping waits for an answer

// what the responder thread needs, lives on the heap so it outlives the starter
typedef struct {
    int fd; // bound udp socket
    int tcp_port; // what we tell the askers
} responder_args;

// answers every discovery ping with the tcp port, never returns
static void *responder_main(void *arg) {
    responder_args *ra=arg;
    char buf[64];

    while (1) {
        struct sockaddr_in from;
        socklen_t flen=sizeof(from); // recvfrom fills in who sent the ping
        // recvfrom sleeps till a datagram lands, returns its size and fills from with the sender's ip and port
        ssize_t n=recvfrom(ra->fd, buf, sizeof(buf), 0, (struct sockaddr *)&from, &flen);
        if (n<(ssize_t)sizeof(struct msg_header)) continue; // error or too short to be ours

        struct msg_header req;
        memcpy(&req, buf, sizeof(req));
        if (ntohl(req.magic)!=MSG_MAGIC || ntohl(req.type)!=MSG_DISCOVER_REQ) continue; // not our ping

        // header and payload go out in one datagram
        struct msg_header hdr;
        struct discover_resp_payload pl;
        hdr.magic=htonl(MSG_MAGIC);
        hdr.type=htonl(MSG_DISCOVER_RESP);
        hdr.payload_len=htonl(sizeof(pl));
        pl.tcp_port=htonl(ra->tcp_port);

        char out[sizeof(hdr)+sizeof(pl)];
        memcpy(out, &hdr, sizeof(hdr));
        memcpy(out+sizeof(hdr), &pl, sizeof(pl));
        // udp has no connection, so sendto needs the asker's address, we reuse the one from recvfrom
        sendto(ra->fd, out, sizeof(out), 0, (struct sockaddr *)&from, flen);
    }
    return NULL;
}

// broadcasts a ping up to 3 times, 0 with ip and port filled in, -1 if nobody answered
// ip_out needs room for 16 chars (INET_ADDRSTRLEN), -1 makes callers use the ip and port from the command line
int udp_discover_scheduler(int discovery_port, char *ip_out, int *port_out) {
    int fd=socket(AF_INET, SOCK_DGRAM, 0);
    if (fd<0) return -1;

    // the os refuses sends to the broadcast address unless SO_BROADCAST is switched on
    int on=1;
    if (setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &on, sizeof(on))<0) {
        close(fd);
        return -1;
    }

    struct sockaddr_in dest;
    memset(&dest, 0, sizeof(dest));
    dest.sin_family=AF_INET;
    dest.sin_addr.s_addr=htonl(INADDR_BROADCAST); // 255.255.255.255, everyone on the local network
    dest.sin_port=htons(discovery_port);

    // the ping is just a header, no payload
    struct msg_header req;
    req.magic=htonl(MSG_MAGIC);
    req.type=htonl(MSG_DISCOVER_REQ);
    req.payload_len=htonl(0);

    for (int i=0; i<DISCOVER_TRIES; i++) {
        if (sendto(fd, &req, sizeof(req), 0, (struct sockaddr *)&dest, sizeof(dest))<0) continue;

        // select sleeps till fd has data or the timeout runs out, returns 0 on timeout
        fd_set rd;
        FD_ZERO(&rd);
        FD_SET(fd, &rd);
        struct timeval tv={DISCOVER_WAIT_SEC, 0}; // seconds, microseconds
        if (select(fd+1, &rd, NULL, NULL, &tv)<=0) continue; // nobody answered in time

        char buf[64];
        struct sockaddr_in from;
        socklen_t flen=sizeof(from);
        ssize_t n=recvfrom(fd, buf, sizeof(buf), 0, (struct sockaddr *)&from, &flen);
        if (n<(ssize_t)(sizeof(struct msg_header)+sizeof(struct discover_resp_payload))) continue;

        struct msg_header hdr;
        struct discover_resp_payload pl;
        memcpy(&hdr, buf, sizeof(hdr));
        memcpy(&pl, buf+sizeof(hdr), sizeof(pl));
        if (ntohl(hdr.magic)!=MSG_MAGIC || ntohl(hdr.type)!=MSG_DISCOVER_RESP) continue; // not our reply

        // inet_ntop turns the binary address into text like "192.168.1.20"
        inet_ntop(AF_INET, &from.sin_addr, ip_out, INET_ADDRSTRLEN);
        *port_out=ntohl(pl.tcp_port);
        close(fd);
        return 0;
    }
    close(fd);
    return -1;
}

// 0 once the responder is running in the background, -1 if the socket or thread failed
int start_udp_responder_thread(int discovery_port, int tcp_port) {
    int fd=socket(AF_INET, SOCK_DGRAM, 0); // AF_INET = ipv4, SOCK_DGRAM = udp
    if (fd<0) return -1;

    // both flags so a quick scheduler restart never gets "address already in use"
    // setsockopt args: socket, level, option, pointer to the value, its size, 1 = switch it on
    int on=1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &on, sizeof(on));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family=AF_INET;
    addr.sin_addr.s_addr=htonl(INADDR_ANY); // all interfaces, so broadcasts reach us too
    addr.sin_port=htons(discovery_port); // htons is htonl for a 16 bit port
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr))<0) {
        close(fd);
        return -1;
    }

    responder_args *ra=malloc(sizeof(responder_args));
    if (!ra) {
        close(fd);
        return -1;
    }
    ra->fd=fd;
    ra->tcp_port=tcp_port;

    pthread_t tid; // pthread_create returns 0 on success, args: id, attrs (NULL = default), function, its argument
    if (pthread_create(&tid, NULL, responder_main, ra)) {
        free(ra);
        close(fd);
        return -1;
    }
    pthread_detach(tid); // nobody joins an endless loop
    return 0;
}
