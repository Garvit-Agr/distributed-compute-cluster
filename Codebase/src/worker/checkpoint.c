#include<stdint.h>
#include"common.h"
#include"worker_ops.h"

// stubs until phase 2: no checkpoints staged or sent yet

int checkpoint_stage_for_job(int job_id,const void *data,uint32_t len){
    (void)job_id;
    (void)data;
    (void)len;
    return 0;
}

void checkpoint_discard_staged(int job_id){
    (void)job_id;
}

int start_checkpoint_poller(int job_id,int sched_fd,const char *ckpt_dir){
    (void)job_id;
    (void)sched_fd;
    (void)ckpt_dir;
    return 0;
}

void stop_and_flush_checkpoint_poller(int job_id,int sched_fd,const char *ckpt_dir){
    (void)job_id;
    (void)sched_fd;
    (void)ckpt_dir;
}
