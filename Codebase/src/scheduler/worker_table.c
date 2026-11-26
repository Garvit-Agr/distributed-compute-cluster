#include <stdio.h>
#include <string.h>
#include <pthread.h>
#include <sys/socket.h>
#include "worker_info.h"
#include "protocol.h"

#define MAX_WORKERS 64

// the registry, only reachable through the functions below
static struct worker_node cluster[MAX_WORKERS];
static int next_worker_id = 1001;
static pthread_mutex_t table_lock;

// one send lock per slot,so two threads never mix their bytes on one worker's socket
pthread_mutex_t send_lock[MAX_WORKERS];

// finds the slot for an id, caller must hold the lock
static struct worker_node *find_worker(int worker_id)
{
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (cluster[i].worker_id == worker_id)
            return &cluster[i];
    }
    return NULL;
}

static const char *state_str(worker_state_t s)
{
    switch (s) {
    case WORKER_ALIVE:     return "ALIVE";
    case WORKER_SUSPECTED: return "SUSPECTED";
    case WORKER_DEAD:      return "DEAD";
    case WORKER_DRAINING:  return "DRAINING";
    }
    return "UNKNOWN";
}

void worker_table_init(void)
{
    pthread_mutex_init(&table_lock, NULL);
    for(int i=0;i<MAX_WORKERS;i++){
        pthread_mutex_init(&send_lock[i],NULL);
    }
    memset(cluster, 0, sizeof(cluster));
}

int worker_register(int socket_fd,int cores,int ram_mb,int gpus)
{
    int id = -1;

    pthread_mutex_lock(&table_lock);

    // empty slot = never used (id 0) or a dead worker
    for (int i = 0; i < MAX_WORKERS; i++) {
        struct worker_node *w = &cluster[i];
        if (w->worker_id != 0 && w->state != WORKER_DEAD)
            continue;

        memset(w, 0, sizeof(*w));
        w->socket_fd = socket_fd;
        w->total_cores = w->free_cores = cores;
        w->total_ram_mb = w->free_ram_mb = ram_mb;
        w->total_gpus = w->free_gpus = gpus;
        w->state = WORKER_ALIVE;
        w->last_heartbeat = time(NULL);
        w->worker_id = next_worker_id++;
        id = w->worker_id;
        break;
    }

    pthread_mutex_unlock(&table_lock);
    return id;
}

// the worker's connection closed,returns 1 if its jobs must be rescued
int worker_mark_disconnected(int worker_id){
    int rescue=0;
    int drained=0;
    pthread_mutex_lock(&table_lock);
    struct worker_node *w=find_worker(worker_id);
    // already DEAD means the monitor has rescued its jobs
    if(w!=NULL && w->state!=WORKER_DEAD){
        if(w->state==WORKER_DRAINING && w->running_jobs_count==0){
            drained=1;
        }
        else{
            rescue=1;
        }
        w->state=WORKER_DEAD;
        w->socket_fd=-1;
    }
    pthread_mutex_unlock(&table_lock);

    if(drained==1){
        log_line("SCHEDULER","Worker %d DRAINING -> left (drain complete,nothing to rescue)",worker_id);
    }
    if(rescue==1){
        log_line("SCHEDULER","Worker %d -> DEAD (connection lost)",worker_id);
    }
    return rescue;
}

int worker_find_match(int cores,int ram_mb,int gpus,struct worker_node *out)
{
    int found = -1;

    pthread_mutex_lock(&table_lock);

    // first ALIVE worker with enough free cores, ram and gpus
    for (int i = 0; i < MAX_WORKERS; i++) {
        struct worker_node *w = &cluster[i];
        if (w->worker_id == 0 || w->state != WORKER_ALIVE)
            continue;
        if (w->free_cores >= cores && w->free_ram_mb >= ram_mb && w->free_gpus >= gpus) {
            *out = *w;
            found = 0;
            break;
        }
    }

    pthread_mutex_unlock(&table_lock);
    return found;
}

int worker_allocate_resources(int worker_id,int cores,int ram_mb,int gpus)
{
    int ret = -1;

    pthread_mutex_lock(&table_lock);
    struct worker_node *w = find_worker(worker_id);
    if (w && w->free_cores >= cores && w->free_ram_mb >= ram_mb && w->free_gpus >= gpus) {
        w->free_cores -= cores;
        w->free_ram_mb -= ram_mb;
        w->free_gpus -= gpus;
        w->running_jobs_count++;
        ret = 0;
    }
    pthread_mutex_unlock(&table_lock);
    return ret;
}

void worker_release_resources(int worker_id,int cores,int ram_mb,int gpus)
{
    pthread_mutex_lock(&table_lock);
    struct worker_node *w = find_worker(worker_id);
    if (w) {
        w->free_cores += cores;
        w->free_ram_mb += ram_mb;
        w->free_gpus += gpus;
        if (w->running_jobs_count > 0)
            w->running_jobs_count--;
    }
    pthread_mutex_unlock(&table_lock);
}

int worker_format_nodes_table(char *buf,size_t len)
{
    size_t offset = 0;
    int n;

    if (len == 0)
        return 0;
    buf[0] = '\0';

    pthread_mutex_lock(&table_lock);

    n = snprintf(buf, len, "--- Cluster Status ---\n%-6s %-10s %-20s %-20s %-16s %s\n","ID", "Status", "Cores (Free/Total)", "RAM (Free/Total)", "GPU (Free/Total)", "Jobs");
    if (n > 0)
        offset += n;

    for (int i = 0; i < MAX_WORKERS && offset < len; i++) {
        struct worker_node *w = &cluster[i];
        char cores[24], ram[24], gpu[24];

        if (w->worker_id == 0 || w->state == WORKER_DEAD)
            continue;

        snprintf(cores, sizeof(cores), "%d / %d", w->free_cores, w->total_cores);
        snprintf(ram, sizeof(ram), "%d / %d", w->free_ram_mb, w->total_ram_mb);
        snprintf(gpu, sizeof(gpu), "%d / %d", w->free_gpus, w->total_gpus);

        n = snprintf(buf + offset, len - offset, "%-6d %-10s %-20s %-20s %-16s %d\n",
                     w->worker_id, state_str(w->state), cores, ram, gpu, w->running_jobs_count);
        if (n > 0)
            offset += n;
    }

    if (offset < len)
        offset += snprintf(buf + offset, len - offset, "----------------------\n");

    pthread_mutex_unlock(&table_lock);

    // snprintf reports what it wanted to write, cap at what actually fit
    if (offset >= len)
        offset = len - 1;
    return (int)offset;
}

// sends to a worker under its send lock,-1 if the worker is unknown or DEAD
int worker_send(int worker_id,uint32_t type,const void *payload,uint32_t len){
    int slot=-1;
    pthread_mutex_lock(&table_lock);
    for(int i=0;i<MAX_WORKERS;i++){
        if(cluster[i].worker_id==worker_id && cluster[i].state!=WORKER_DEAD){
            slot=i;
        }
    }
    int fd=-1;
    if(slot!=-1){
        fd=cluster[slot].socket_fd;
    }
    pthread_mutex_unlock(&table_lock);
    if(slot==-1){
        return -1;
    }

    pthread_mutex_lock(&send_lock[slot]);
    int result=send_packet(fd,type,payload,len);
    pthread_mutex_unlock(&send_lock[slot]);
    return result;
}

// saves a heartbeat,a SUSPECTED worker is ALIVE again,-1 if unknown or DEAD
int worker_heartbeat(int worker_id,double cpu_load_pct,int running_jobs){
    // running_jobs is not needed,the scheduler counts each worker's jobs itself
    (void)running_jobs;
    int result=-1;
    int came_back=0;
    pthread_mutex_lock(&table_lock);
    struct worker_node *w=find_worker(worker_id);
    if(w!=NULL && w->state!=WORKER_DEAD){
        w->last_heartbeat=time(NULL);
        w->missed_heartbeats=0;
        w->cpu_load_pct=cpu_load_pct;
        if(w->state==WORKER_SUSPECTED){
            w->state=WORKER_ALIVE;
            came_back=1;
        }
        result=0;
    }
    pthread_mutex_unlock(&table_lock);

    if(came_back==1){
        log_line("SCHEDULER","Worker %d SUSPECTED -> ALIVE",worker_id);
    }
    return result;
}

// a draining worker finishes its jobs but never gets new ones
void worker_set_draining(int worker_id){
    const char *old="";
    pthread_mutex_lock(&table_lock);
    struct worker_node *w=find_worker(worker_id);
    if(w!=NULL && (w->state==WORKER_ALIVE || w->state==WORKER_SUSPECTED)){
        old=state_str(w->state);
        w->state=WORKER_DRAINING;
    }
    pthread_mutex_unlock(&table_lock);

    if(old[0]!='\0'){
        log_line("SCHEDULER","Worker %d %s -> DRAINING",worker_id,old);
    }
}

// copies one ALIVE worker into out,0 if found,-1 if unknown or not ALIVE
int worker_get_alive(int worker_id,struct worker_node *out){
    int result=-1;
    pthread_mutex_lock(&table_lock);
    struct worker_node *w=find_worker(worker_id);
    if(w!=NULL && w->state==WORKER_ALIVE){
        *out=*w;
        result=0;
    }
    pthread_mutex_unlock(&table_lock);
    return result;
}

// cores of every worker that isn't DEAD,for the fair-share quota
int worker_total_cores(void){
    int total=0;
    pthread_mutex_lock(&table_lock);
    for(int i=0;i<MAX_WORKERS;i++){
        if(cluster[i].worker_id!=0 && cluster[i].state!=WORKER_DEAD){
            total=total+cluster[i].total_cores;
        }
    }
    pthread_mutex_unlock(&table_lock);
    return total;
}

// once a second,marks workers SUSPECTED or DEAD when their heartbeats are late
void *heartbeat_monitor(void *arg){
    while(1){
        sleep(1);
        int suspected[MAX_WORKERS];
        int dead[MAX_WORKERS];
        int n_suspected=0;
        int n_dead=0;
        time_t now=time(NULL);

        pthread_mutex_lock(&table_lock);
        for(int i=0;i<MAX_WORKERS;i++){
            struct worker_node *w=&cluster[i];
            if(w->worker_id==0 || w->state==WORKER_DEAD){
                continue;
            }
            // a heartbeat counts as missed once it is more than a second late
            w->missed_heartbeats=(now-w->last_heartbeat-1)/HEARTBEAT_INTERVAL_SEC;
            if(w->missed_heartbeats>=MAX_MISSED_HEARTBEATS){
                w->state=WORKER_DEAD;
                // closing the socket ends its connection,so if it comes back it registers again
                shutdown(w->socket_fd,SHUT_RDWR);
                dead[n_dead]=w->worker_id;
                n_dead++;
            }
            else if(w->missed_heartbeats>=1 && w->state==WORKER_ALIVE){
                w->state=WORKER_SUSPECTED;
                suspected[n_suspected]=w->worker_id;
                n_suspected++;
            }
        }
        pthread_mutex_unlock(&table_lock);

        // logs and events after unlocking,so clients never wait on the worker table
        char text[100];
        for(int i=0;i<n_suspected;i++){
            log_line("SCHEDULER","Worker %d ALIVE -> SUSPECTED (missed heartbeat)",suspected[i]);
            sprintf(text,"[Event] WARNING: Worker %d SUSPECTED (missed heartbeat).\n",suspected[i]);
            warn_worker_jobs(suspected[i],text);
        }
        for(int i=0;i<n_dead;i++){
            log_line("SCHEDULER","Worker %d -> DEAD (%d missed heartbeats)",dead[i],MAX_MISSED_HEARTBEATS);
            sprintf(text,"[Event] WARNING: Worker %d DEAD.\n",dead[i]);
            warn_worker_jobs(dead[i],text);
            rescue_dead_worker_jobs(dead[i]);
        }
    }
    return arg;
}

// starts the heartbeat monitor in the background
void start_heartbeat_monitor(void){
    pthread_t thread;
    pthread_create(&thread,NULL,heartbeat_monitor,NULL);
    pthread_detach(thread);
}

// 1 if this worker already has the binary in its cache
int has_binary(struct worker_node *w,const char *sha){
    if(sha==NULL || sha[0]=='\0'){
        return 0;
    }
    return cache_tracker_has_sha(w->worker_id,sha);
}

// 1 if worker a is a better pick than b: idle first,then cached binary,then lower CPU,then fewer jobs
int less_busy(struct worker_node *a,struct worker_node *b,const char *sha){
    // an idle worker (no running jobs) always beats a busy one
    if(a->running_jobs_count==0 && b->running_jobs_count>0){
        return 1;
    }
    if(a->running_jobs_count>0 && b->running_jobs_count==0){
        return 0;
    }
    // both idle or both busy: the one that has the binary wins
    if(has_binary(a,sha)==1 && has_binary(b,sha)==0){
        return 1;
    }
    if(has_binary(a,sha)==0 && has_binary(b,sha)==1){
        return 0;
    }
    if(a->cpu_load_pct<b->cpu_load_pct){
        return 1;
    }
    if(a->cpu_load_pct==b->cpu_load_pct && a->running_jobs_count<b->running_jobs_count){
        return 1;
    }
    return 0;
}

// best ALIVE worker with room for the job,skips exclude_worker_id (>0),runner_up is the next best,returns how many had room
int worker_choose_best_ex(int cores,int ram_mb,int gpus,const char *sha,int exclude_worker_id,struct worker_node *best,struct worker_node *runner_up){
    int count=0;
    pthread_mutex_lock(&table_lock);
    for(int i=0;i<MAX_WORKERS;i++){
        struct worker_node *w=&cluster[i];
        if(w->worker_id==0 || w->state!=WORKER_ALIVE){
            continue;
        }
        if(w->worker_id==exclude_worker_id){
            continue;
        }
        if(w->free_cores<cores || w->free_ram_mb<ram_mb || w->free_gpus<gpus){
            continue;
        }
        count++;
        if(count==1){
            *best=*w;
        }
        else if(less_busy(w,best,sha)==1){
            *runner_up=*best;
            *best=*w;
        }
        else if(count==2 || less_busy(w,runner_up,sha)==1){
            *runner_up=*w;
        }
    }
    pthread_mutex_unlock(&table_lock);

    // no other worker has room,so the job may go back to the one it left
    if(count==0 && exclude_worker_id>0){
        return worker_choose_best_ex(cores,ram_mb,gpus,sha,0,best,runner_up);
    }
    return count;
}

// same without skipping any worker
int worker_choose_best_sha(int cores,int ram_mb,int gpus,const char *sha,struct worker_node *best,struct worker_node *runner_up){
    return worker_choose_best_ex(cores,ram_mb,gpus,sha,0,best,runner_up);
}

// same without a binary,used when no hash is known
int worker_choose_best(int cores,int ram_mb,int gpus,struct worker_node *best,struct worker_node *runner_up){
    return worker_choose_best_sha(cores,ram_mb,gpus,"",best,runner_up);
}
