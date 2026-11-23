#include <stdio.h>
#include <string.h>
#include <time.h>
#include <pthread.h>
#include "common.h"
#include "protocol.h"
#include "job.h"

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

// empty table,the timer thread comes in 2.2B
void cron_manager_init(void){
    pthread_mutex_lock(&cron_lock);
    memset(templates,0,sizeof(templates)); // every slot inactive
    next_cron_id=1;
    pthread_mutex_unlock(&cron_lock);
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
            t->run_count=0; // goes up when a copy is actually injected (2.2B)
            t->next_run_time=time(NULL)+req->every_sec; // run #1 goes in right away in 2.2B,the rest every_sec apart
            id=t->cron_id;
            break;
        }
    }
    pthread_mutex_unlock(&cron_lock);

    if(id>0){
        log_line("SCHEDULER","Cron %d registered by %s (every %ds): %s",id,owner,req->every_sec,req->binary_path);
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
        snprintf(e->command,sizeof(e->command),"%s",t->req.binary_path); // 256 into 128,cut short if it's longer
    }
    pthread_mutex_unlock(&cron_lock);
}
