#include <string.h>
#include "common.h"
#include "protocol.h"
#include "job.h"

// stubs for now,templates and the timer thread come in phase 2

void cron_manager_init(void){
}

// no template table yet,so it's always full
int cron_register_template(const struct job_submit_payload *req,const char *owner){
    (void)req;
    (void)owner;
    return -1;
}

int cron_cancel_template(int cron_id,const char *requester){
    (void)cron_id;
    (void)requester;
    return -1; // no such cron
}

// empty list,zeroed so no leftover bytes go out on the socket
void cron_get_list(struct cron_list_resp_payload *resp){
    memset(resp,0,sizeof(*resp)); // count ends up 0
}
