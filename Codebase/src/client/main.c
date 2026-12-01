#include <ctype.h>
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

#include "protocol.h"
#include "client_ops.h"

// ctrl+c, stops showing logs -f output and lets the prompt come back instead of killing the client
void handle_sigint(int sig) {
    (void)sig; // not needed
    logs_job=-1; // the listener drops log packets while this is -1
    ssize_t r=write(STDOUT_FILENO, "\n", 1); // write is safe inside a signal handler, printf is not
    (void)r;
}

// message on stderr, then exit with 1
void die(char *msg) {
    fprintf(stderr, "%s\n", msg);
    exit(EXIT_FAILURE);
}

// 1 to 31 chars, only letters, digits, _ - and .
int validate_username(const char *username) {
    size_t len=strlen(username);
    if (len<1 || len>31) return 0;
    for (size_t i=0; i<len; i++) // the unsigned char cast keeps isalnum safe on odd bytes
        if (!isalnum((unsigned char)username[i]) && username[i]!='_' && username[i]!='-' && username[i]!='.') return 0;
    return 1;
}

// args, find the scheduler, connect, ask for a username, send the login
int main(int argc, char **argv) {
    char *ip=NULL, *user=NULL;
    int port=0, dport=DEFAULT_DISCOVERY_PORT;
    int i=1;

    signal(SIGPIPE, SIG_IGN); // a send to a closed socket should fail with an error, not kill the client

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler=handle_sigint;
    // sa_flags stays 0 on purpose, no SA_RESTART, so ctrl+c cuts fgets short instead of letting it carry on
    sigaction(SIGINT, &sa, NULL);

    // <ip> <port> comes first if given, it is only the fallback
    if (argc>=3 && argv[1][0]!='-') {
        ip=argv[1];
        port=atoi(argv[2]);
        i=3;
    }
    for (; i<argc; i++) {
        if (!strcmp(argv[i], "-user") && i+1<argc) user=argv[++i];
        else if (!strcmp(argv[i], "-discovery-port") && i+1<argc) dport=atoi(argv[++i]);
        else die("usage: ./client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]");
    }

    char *fallback_ip=ip; // kept for reconnects, ip gets replaced if discovery finds the scheduler
    int fallback_port=port;

    // discovery first, the command line address only if every ping got no answer
    char found[INET_ADDRSTRLEN];
    int fport;
    if (udp_discover_scheduler(dport, found, &fport)==0) {
        ip=found;
        port=fport;
        printf("[Client] Scheduler found at %s:%d.\n", ip, port);
    }
    else {
        if (!ip || port<=0) die("no discovery reply and no fallback address given");
        printf("[Client] No discovery reply, using fallback %s:%d\n", ip, port);
    }

    volatile int fd=socket(AF_INET, SOCK_STREAM, 0); // SOCK_STREAM = tcp, volatile because the listener thread swaps it after a reconnect
    if (fd<0) die("socket failed");
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family=AF_INET;
    addr.sin_port=htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr)!=1) die("client: bad scheduler ip"); // text ip to binary, 1 = ok
    // connect starts the tcp handshake, returns 0 once the scheduler accepted
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr))<0) die("client: cannot connect to scheduler");
    printf("[Client] Connected to Scheduler.\n");

    char name[64];
    if (user && validate_username(user)) strcpy(name, user); // fits, validate_username caps it at 31
    else {
        if (user) printf("Invalid username from -user.\n");
        while (1) {
            printf("Username: ");
            fflush(stdout); // the prompt has no newline, flush so it shows up
            if (!fgets(name, sizeof(name), stdin)) die("input ended early");
            name[strcspn(name, "\n")]=0; // strcspn finds the newline, overwrite it with the end of string
            if (validate_username(name)) break;
            printf("Invalid username, use 1 to 31 letters, digits, _ - or .\n");
        }
    }

    struct login_payload lp;
    memset(&lp, 0, sizeof(lp));
    strncpy(lp.username, name, sizeof(lp.username)-1); // memset left a 0 at the end already
    if (send_packet(fd, MSG_CLIENT_LOGIN, &lp, sizeof(lp))<0) die("client: login send failed");
    printf("Logged in as %s.\n", name);
    start_event_listener_thread(&fd, name, dport, fallback_ip, fallback_port);

    // one command per line till stdin ends (ctrl+d)
    char line[512];
    while (1) {
        logs_mid=0; // back at a prompt
        printf("client> ");
        fflush(stdout);
        if (!fgets(line, sizeof(line), stdin)) {
            if (ferror(stdin) && errno==EINTR) { // ctrl+c cut fgets short, that is not the end of input
                clearerr(stdin); // fgets keeps failing till the error flag is wiped
                continue;
            }
            break; // real end of input (ctrl+d)
        }
        line[strcspn(line, "\n")]=0;
        if (line[0]) handle_user_command(line, fd);
    }
    // no close(fd) here, it would wake the listener into a reconnect, exiting closes the socket anyway
    return 0;
}
