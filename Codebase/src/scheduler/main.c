#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include "common.h"
#include "protocol.h"
#include "job.h"

// filled in from the command line
int tcp_port=0;
int discovery_port=DEFAULT_DISCOVERY_PORT;
sched_algo_t scheduler_algo=ALGO_FIFO;

// true if the port is a number from 1 to 65535
int valid_port(int port){
    if(port>=1 && port<=65535){
        return 1;
    }
    return 0;
}

// reads ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>],0 if ok,-1 if not
int parse_args(int argc,char *argv[]){
    if(argc!=3 && argc!=5){
        return -1;
    }

    tcp_port=atoi(argv[1]);
    if(!valid_port(tcp_port)){
        return -1;
    }

    if(strcmp(argv[2],"FIFO")==0){
        scheduler_algo=ALGO_FIFO;
    }
    else if(strcmp(argv[2],"PRIORITY")==0){
        scheduler_algo=ALGO_PRIORITY;
    }
    else{
        return -1;
    }

    if(argc==5){
        if(strcmp(argv[3],"-discovery-port")!=0){
            return -1;
        }
        discovery_port=atoi(argv[4]);
        if(!valid_port(discovery_port)){
            return -1;
        }
    }
    return 0;
}

// opens the TCP socket that workers and clients connect to,-1 on error
int open_listen_socket(int port){
    int fd=socket(AF_INET,SOCK_STREAM,0);
    if(fd==-1){
        return -1;
    }

    // lets us restart the scheduler right away on the same port
    int yes=1;
    setsockopt(fd,SOL_SOCKET,SO_REUSEADDR,&yes,sizeof(yes));

    struct sockaddr_in addr;
    memset(&addr,0,sizeof(addr));
    addr.sin_family=AF_INET;
    addr.sin_addr.s_addr=htonl(INADDR_ANY);
    addr.sin_port=htons(port);

    if(bind(fd,(struct sockaddr *)&addr,sizeof(addr))==-1){
        close(fd);
        return -1;
    }
    if(listen(fd,64)==-1){
        close(fd);
        return -1;
    }
    return fd;
}

// one thread per worker or client,the messages get handled here in later commits
void *handle_connection(void *arg){
    int fd=*(int *)arg;
    free(arg);
    close(fd);
    return NULL;
}

int main(int argc,char *argv[]){
    if(parse_args(argc,argv)==-1){
        printf("Usage: ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]\n");
        return 1;
    }

    // a client leaving mid-send should not kill the scheduler
    signal(SIGPIPE,SIG_IGN);

    int listen_fd=open_listen_socket(tcp_port);
    if(listen_fd==-1){
        printf("Could not listen on port %d\n",tcp_port);
        return 1;
    }

    // which algorithm we run,for the start log
    char *algo_name="FIFO";
    if(scheduler_algo==ALGO_PRIORITY){
        algo_name="PRIORITY";
    }
    log_line("SCHEDULER","Started on port %d. Algorithm: %s",tcp_port,algo_name);

    // answers workers and clients looking for us on UDP
    if(start_udp_responder_thread(discovery_port,tcp_port)==-1){
        log_line("SCHEDULER","Could not start discovery on UDP port %d",discovery_port);
    }
    else{
        log_line("SCHEDULER","Discovery responder listening on UDP port %d.",discovery_port);
    }
    log_line("SCHEDULER","Listening for incoming connections...");

    while(1){
        int fd=accept(listen_fd,NULL,NULL);
        if(fd==-1){
            continue;
        }
        int *fd_copy=malloc(sizeof(int));
        *fd_copy=fd;
        pthread_t thread;
        pthread_create(&thread,NULL,handle_connection,fd_copy);
        pthread_detach(thread);
    }
    return 0;
}
