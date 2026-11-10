#include "common.h"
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

int main(int argc,char *argv[]){
    if(parse_args(argc,argv)==-1){
        printf("Usage: ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]\n");
        return 1;
    }
    return 0;
}
