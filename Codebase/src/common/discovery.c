#include "protocol.h"

// stub, -1 makes callers fall back to the ip and port from the command line
int udp_discover_scheduler(int discovery_port, char *ip_out, int *port_out) {
    (void)discovery_port;
    (void)ip_out;
    (void)port_out;
    return -1;
}

// stub, does nothing yet
int start_udp_responder_thread(int discovery_port, int tcp_port) {
    (void)discovery_port;
    (void)tcp_port;
    return 0;
}
