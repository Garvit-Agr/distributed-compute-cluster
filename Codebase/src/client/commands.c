#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protocol.h"
#include "job.h"
#include "client_ops.h"

// job_state_t values in order, so the number in a status reply becomes a name
static const char *state_name[]={"WAITING", "QUEUED", "RUNNING", "COMPLETED", "FAILED", "CANCELLED", "LOST", "FAILED_PERMANENT"};

// splits "submit <binary> -cores n -ram MB -time s -prio 1-3 [-gpu n]" into out, 0 ok, -1 bad input
int parse_submit_command(const char *cmd_line, struct job_submit_payload *out) {
    char *copy=strdup(cmd_line); // strtok_r writes into the string, so it gets a copy
    if (!copy) return -1;
    memset(out, 0, sizeof(*out)); // gpus stays 0 when -gpu is left out

    char *save; // strtok_r keeps its place in here between calls
    int ok=1, got=0; // got has one bit per required flag: cores 1, ram 2, time 4, prio 8

    strtok_r(copy, " \t", &save); // skips the word "submit"
    char *tok=strtok_r(NULL, " \t", &save); // the binary
    if (!tok || strlen(tok)>=sizeof(out->binary_path)) ok=0;
    else strcpy(out->binary_path, tok);

    while (ok && (tok=strtok_r(NULL, " \t", &save))!=NULL) {
        char *val=strtok_r(NULL, " \t", &save);
        size_t vl=val ? strlen(val) : 0;
        if (vl==0 || vl>9 || strspn(val, "0123456789")!=vl) { // digits only, so junk and negatives fail
            ok=0;
            break;
        }
        int n=atoi(val);
        if (!strcmp(tok, "-cores") && n>=1) {
            out->cores=n;
            got|=1;
        }
        else if (!strcmp(tok, "-ram") && n>=1) {
            out->ram_mb=n;
            got|=2;
        }
        else if (!strcmp(tok, "-time") && n>=1) {
            out->time_sec=n;
            got|=4;
        }
        else if (!strcmp(tok, "-prio") && n>=1 && n<=3) {
            out->prio=n;
            got|=8;
        }
        else if (!strcmp(tok, "-gpu")) out->gpus=n;
        else ok=0; // unknown flag, or a number out of range
    }
    free(copy);
    return (ok && got==15) ? 0 : -1;
}

// sends one line from the prompt as the matching request, replies are not read here yet
void handle_user_command(const char *cmd_line, int server_fd) {
    char word[16];
    if (sscanf(cmd_line, "%15s", word)!=1) return; // blank line

    int r=0; // send_packet result, -1 if the scheduler is gone
    if (!strcmp(word, "nodes")) r=send_packet(server_fd, MSG_NODES_REQ, NULL, 0);
    else if (!strcmp(word, "status")) {
        struct status_req_payload p;
        if (sscanf(cmd_line, "status %d", &p.job_id)!=1) printf("usage: status <job_id>\n");
        else r=send_packet(server_fd, MSG_STATUS_REQ, &p, sizeof(p));
    }
    else if (!strcmp(word, "logs")) {
        struct logs_req_payload p;
        if (sscanf(cmd_line, "logs %d", &p.job_id)!=1 || p.job_id<=0) printf("usage: logs <job_id> [-f]\n");
        else {
            p.follow=strstr(cmd_line, "-f")!=NULL; // -f anywhere on the line means follow
            logs_job=p.job_id;
            r=send_packet(server_fd, MSG_LOGS_REQ, &p, sizeof(p));
        }
    }
    else if (!strcmp(word, "submit")) {
        struct job_submit_payload p;
        if (parse_submit_command(cmd_line, &p)<0) printf("usage: submit <binary> -cores <n> -ram <MB> -time <s> -prio <1-3> [-gpu <n>]\n");
        else r=send_packet(server_fd, MSG_JOB_SUBMIT, &p, sizeof(p));
    }
    else if (!strcmp(word, "cancel")) {
        char *end;
        long id=strtol(cmd_line+6, &end, 10); // reads the number after "cancel", end points at the first char it didn't use
        while (*end==' ' || *end=='\t') end++;
        if (end==cmd_line+6 || *end || id<=0 || id>INT32_MAX) printf("usage: cancel <job_id>\n"); // no number, junk after it, or not a valid id
        else {
            struct cancel_payload p={.job_id=(int32_t)id};
            r=send_packet(server_fd, MSG_CANCEL, &p, sizeof(p)); // the reply comes back on the listener thread
        }
    }
    else printf("unknown command, try nodes, submit, status, logs or cancel\n");

    if (r<0) printf("[Client] could not reach the scheduler\n");
}

// prints a status reply like the spec's 5D example, live numbers while running, final ones once it's done
void print_status_reply(const struct status_resp_payload *r) {
    if (!r->found) {
        printf("[Client] Job %d not found.\n", r->job_id);
        return;
    }
    const char *sn=(unsigned)r->state<sizeof(state_name)/sizeof(state_name[0]) ? state_name[r->state] : "UNKNOWN";
    printf("Job %d [%s]\n", r->job_id, sn);
    printf("  - User: %s\n", r->owner);
    if (r->retry_count>0) printf("  - Attempts: %d\n", r->retry_count+1); // +1 counts the current run, same as the "(attempt n)" events

    if (r->state==JOB_RUNNING) {
        printf("  - Current RAM: %" PRIu64 "MB / %dMB Limit\n", r->cur_ram_mb, r->ram_limit_mb); // PRIu64 is the right printf letter for uint64_t on every platform
        printf("  - Page Faults: %" PRIu64 "\n", r->page_faults);
        printf("  - CPU Time: %.1fs\n", r->cpu_time_ms/1000.0);
    }
    else if (r->state==JOB_COMPLETED || r->state==JOB_FAILED || r->state==JOB_FAILED_PERMANENT || r->state==JOB_CANCELLED) {
        printf("  - Peak RAM: %" PRIu64 "MB\n", r->peak_ram_mb);
        printf("  - Page Faults: %" PRIu64 "\n", r->page_faults);
        printf("  - CPU Time: %.1fs\n", r->cpu_time_ms/1000.0);
        if (r->state==JOB_COMPLETED || r->state==JOB_FAILED) printf("  - Exit Code: %d\n", r->exit_code);
    }
    if (r->fail_reason[0]) printf("  - Reason: %.*s\n", (int)sizeof(r->fail_reason), r->fail_reason); // %.*s stops at the array end even without a 0

    // a queued, waiting or lost job isn't on any worker right now, even if an old attempt was
    int on_worker=r->state!=JOB_QUEUED && r->state!=JOB_WAITING && r->state!=JOB_LOST && r->assigned_worker_id>0;
    if (on_worker) printf("[Job %d] Assigned to: Worker %d\n", r->job_id, r->assigned_worker_id);
    else printf("[Job %d] Assigned to: None\n", r->job_id);
}
