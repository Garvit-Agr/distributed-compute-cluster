#include <stdio.h>
#include <string.h>
#include <time.h>
#include <pthread.h>
#include <unistd.h>
#include "common.h"
#include "protocol.h"
#include "job.h"
#include "worker_ops.h" // compute_file_sha256,the scheduler uses it too

// from main.c
extern sched_algo_t scheduler_algo;

// one -every template,its copies are made from req
struct cron_template {
    int32_t cron_id;
    int active; // 1 while it still makes copies,0 once cancelled or never used
    int32_t every_sec;
    time_t next_run_time; // when the next copy is due
    int32_t run_count; // copies made so far
    char owner[32];
    struct job_submit_payload req; // the original submit,no binary bytes in it
};

// every template,a cancelled slot can be reused but its id never is
static struct cron_template templates[MAX_CRON_TEMPLATES];
static int32_t next_cron_id=1; // template ids have their own numbering,from 1
static pthread_mutex_t cron_lock=PTHREAD_MUTEX_INITIALIZER;

// makes one copy of a template as a normal job,call with no locks held
static void cron_spawn_instance(int32_t cron_id,const struct job_submit_payload *req,const char *owner){
    // same fields main.c fills for a normal submit,plus the cron ones
    job_t j={0};
    snprintf(j.owner,sizeof(j.owner),"%s",owner);
    snprintf(j.binary_path,sizeof(j.binary_path),"%s",req->binary_path);
    j.req_cores=req->cores;
    j.req_ram_mb=req->ram_mb;
    j.req_gpus=req->gpus;
    j.time_limit_sec=req->time_sec;
    j.base_prio=req->prio;
    j.effective_prio=req->prio;
    j.preemptible=req->preemptible;
    j.group_id=req->group_id;
    j.is_cron_instance=1;
    j.cron_template_id=cron_id;
    j.every_sec=req->every_sec;
    j.submit_time=time(NULL);
    j.is_path_cmd=is_path_command(req->binary_path);
    // hashed every run,the file can change between copies,PATH commands stay ""
    if(j.is_path_cmd==0 && compute_file_sha256(req->binary_path,j.sha256_hex)<0){
        j.sha256_hex[0]='\0'; // can't read it now,the pass reports that when it tries to send the file
    }

    job_t *job=job_table_register(&j);
    unsigned int job_id=job->job_id;
    int rc=dependency_register_job(job,req); // takes job_table_lock,pushes it to the queue
    if(rc==QUEUE_FULL){
        // dependency_register_job already marked it FAILED,this run just doesn't count
        log_line("SCHEDULER","Cron %d skipped a run,queue full (Job %u FAILED)",cron_id,job_id);
        return;
    }

    // count the run only if the template is still there,a cancel can land while we were spawning
    int run=0;
    pthread_mutex_lock(&cron_lock);
    for(int i=0;i<MAX_CRON_TEMPLATES;i++){
        if(templates[i].cron_id==cron_id){
            run=++templates[i].run_count;
            break;
        }
    }
    pthread_mutex_unlock(&cron_lock);

    char text[128];
    snprintf(text,sizeof(text),"[Event] Cron %d injected Job %u (run #%d).\n",cron_id,job_id,run);
    log_line("SCHEDULER","Cron %d injected Job %u (run #%d)",cron_id,job_id,run);
    push_event(owner,text);
    run_scheduling_pass(scheduler_algo); // the copy can start right away
}

// a template that's due,copied out so it can be spawned after cron_lock is let go
struct due_run {
    int32_t cron_id;
    char owner[32];
    struct job_submit_payload req;
};

// wakes every second and drops a copy of each due template into the queue
static void *cron_timer_loop(void *arg){
    (void)arg;
    static struct due_run due[MAX_CRON_TEMPLATES]; // about 32 KB,static since only this one thread uses it
    while(1){
        sleep(1);
        int n=0;
        time_t now=time(NULL);
        pthread_mutex_lock(&cron_lock);
        for(int i=0;i<MAX_CRON_TEMPLATES;i++){
            struct cron_template *t=&templates[i];
            if(t->active==1 && now>=t->next_run_time){
                due[n].cron_id=t->cron_id;
                strcpy(due[n].owner,t->owner);
                due[n].req=t->req;
                n++;
                t->next_run_time=now+t->every_sec; // from now,so a late tick never fires a burst of copies
            }
        }
        pthread_mutex_unlock(&cron_lock);

        // spawning takes job_table_lock and clients_lock,never while holding cron_lock
        for(int i=0;i<n;i++){
            cron_spawn_instance(due[i].cron_id,&due[i].req,due[i].owner);
        }
    }
    return NULL;
}

// empty table,then starts the 1 s timer thread,main.c calls it once at startup
void cron_manager_init(void){
    pthread_mutex_lock(&cron_lock);
    memset(templates,0,sizeof(templates)); // every slot inactive
    next_cron_id=1;
    pthread_mutex_unlock(&cron_lock);

    pthread_t tid;
    if(pthread_create(&tid,NULL,cron_timer_loop,NULL)!=0){
        log_line("SCHEDULER","Error: could not start the cron timer thread");
        return;
    }
    pthread_detach(tid); // runs as long as the scheduler does,nobody joins it
}

// stores a new template,returns its id,-1 if the table is full
int cron_register_template(const struct job_submit_payload *req,const char *owner){
    if(req->every_sec<=0){
        return -1; // the client already rejects this,just in case
    }

    int id=-1;
    pthread_mutex_lock(&cron_lock);
    for(int i=0;i<MAX_CRON_TEMPLATES;i++){
        if(templates[i].active==0){
            struct cron_template *t=&templates[i];
            memset(t,0,sizeof(*t));
            t->cron_id=next_cron_id++;
            t->active=1;
            t->every_sec=req->every_sec;
            t->req=*req;
            snprintf(t->owner,sizeof(t->owner),"%s",owner);
            t->run_count=0; // goes up when a copy is actually injected
            t->next_run_time=time(NULL)+req->every_sec; // run #1 goes in right below,the rest every_sec apart
            id=t->cron_id;
            break;
        }
    }
    pthread_mutex_unlock(&cron_lock);

    if(id>0){
        log_line("SCHEDULER","Cron %d registered by %s (every %ds): %s",id,owner,req->every_sec,req->binary_path);
        cron_spawn_instance(id,req,owner); // the first copy goes in straight away
    }
    return id;
}

// stops future copies only,ones already queued or running are left alone
// 0 ok,-1 no such cron (or already cancelled),-2 not the owner
int cron_cancel_template(int cron_id,const char *requester){
    int result=-1;
    pthread_mutex_lock(&cron_lock);
    for(int i=0;i<MAX_CRON_TEMPLATES;i++){
        struct cron_template *t=&templates[i];
        if(t->active==1 && t->cron_id==cron_id){
            if(strcmp(t->owner,requester)!=0){
                result=-2;
            }
            else{
                t->active=0;
                result=0;
            }
            break;
        }
    }
    pthread_mutex_unlock(&cron_lock);

    if(result==0){
        log_line("SCHEDULER","Cron %d cancelled by %s",cron_id,requester);
    }
    return result;
}

// copies every active template into the crons reply
void cron_get_list(struct cron_list_resp_payload *resp){
    memset(resp,0,sizeof(*resp)); // count starts at 0,no leftover bytes go out on the socket
    pthread_mutex_lock(&cron_lock);
    for(int i=0;i<MAX_CRON_TEMPLATES;i++){
        struct cron_template *t=&templates[i];
        if(t->active==0){
            continue;
        }
        struct cron_entry_info *e=&resp->entries[resp->count++];
        e->cron_id=t->cron_id;
        e->every_sec=t->every_sec;
        e->run_count=t->run_count;
        snprintf(e->owner,sizeof(e->owner),"%s",t->owner);
        snprintf(e->command,sizeof(e->command),"%.127s",t->req.binary_path); // 256 into 128,.127 tells gcc the cut is on purpose
    }
    pthread_mutex_unlock(&cron_lock);
}
