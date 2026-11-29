#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protocol.h"
#include "job.h"
#include "client_ops.h"

// job_state_t values in order, so the number in a status reply becomes a name
static const char *state_name[]={"WAITING", "QUEUED", "RUNNING", "COMPLETED", "FAILED", "CANCELLED", "LOST", "FAILED_PERMANENT"};

// reads "1,2,g3" into the job ids and group ids of out, 0 ok, -1 bad list
static int parse_depends_on(char *list, struct job_submit_payload *out) {
    if (list[0]==',' || list[strlen(list)-1]==',' || strstr(list, ",,")) return -1; // ",1", "1," or "1,,2" has an empty part strtok_r would skip
    char *save;
    for (char *t=strtok_r(list, ",", &save); t; t=strtok_r(NULL, ",", &save)) {
        int is_group=(t[0]=='g' || t[0]=='G');
        char *num=is_group ? t+1 : t;
        size_t nl=strlen(num);
        if (nl==0 || nl>9 || strspn(num, "0123456789")!=nl || atoi(num)<1) return -1; // digits only, so 0, -1 and junk fail
        if (is_group) {
            if (out->n_dep_groups>=MAX_SUBMIT_GROUPS) return -1;
            out->dep_groups[out->n_dep_groups++]=atoi(num);
        }
        else {
            if (out->n_deps>=MAX_SUBMIT_DEPS) return -1;
            out->deps[out->n_deps++]=atoi(num);
        }
    }
    return 0;
}

// splits "submit <binary> -cores n -ram MB -time s -prio 1-3 [-gpu n] [-depends-on 1,g3] [-group n] [-preemptible] [-every s]" into out
// 0 ok, -1 bad input, -2 -every given together with -depends-on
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
        if (!strcmp(tok, "-preemptible")) { // the only flag with no value after it
            out->preemptible=1;
            continue;
        }
        char *val=strtok_r(NULL, " \t", &save);
        if (val && !strcmp(tok, "-depends-on")) {
            if (out->n_deps || out->n_dep_groups || parse_depends_on(val, out)<0) ok=0; // given twice counts as bad too
            continue;
        }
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
        else if (!strcmp(tok, "-group") && n>=1) out->group_id=n;
        else if (!strcmp(tok, "-every") && n>=1) out->every_sec=n;
        else ok=0; // unknown flag, or a number out of range
    }
    free(copy);
    if (!ok || got!=15) return -1;
    if (out->every_sec>0 && (out->n_deps>0 || out->n_dep_groups>0)) return -2; // the spec doesn't allow these two together
    return 0;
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
            if (logs_job==-1) pending_clear(&logs_pending); // after ctrl+c the stopped follow may never send its eof
            logs_job=p.job_id;
            pending_push(&logs_pending, p.job_id); // before sending, the reply can beat us otherwise
            r=send_packet(server_fd, MSG_LOGS_REQ, &p, sizeof(p));
            if (r<0) pending_undo(&logs_pending);
        }
    }
    else if (!strcmp(word, "submit")) {
        struct job_submit_payload p;
        int pr=parse_submit_command(cmd_line, &p);
        if (pr==-2) printf("[Client] -every cannot be combined with -depends-on\n");
        else if (pr<0) printf("usage: submit <binary> -cores <n> -ram <MB> -time <s> -prio <1-3> [-gpu <n>] [-depends-on <id|g<id>,...>] [-group <n>] [-preemptible] [-every <s>]\n");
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
    else if (!strcmp(word, "crons")) r=send_packet(server_fd, MSG_CRON_LIST, NULL, 0); // the table comes back on the listener thread
    else if (!strcmp(word, "cancel-cron")) {
        char *end;
        long id=strtol(cmd_line+11, &end, 10); // same checks as cancel, 11 skips "cancel-cron"
        while (*end==' ' || *end=='\t') end++;
        if (end==cmd_line+11 || *end || id<=0 || id>INT32_MAX) printf("usage: cancel-cron <cron_id>\n");
        else {
            struct cron_cancel_req_payload p={.cron_id=(int32_t)id};
            r=send_packet(server_fd, MSG_CRON_CANCEL, &p, sizeof(p));
        }
    }
    else if (!strcmp(word, "migrate")) {
        char *end;
        long id=strtol(cmd_line+7, &end, 10); // same checks as cancel, 7 skips "migrate"
        while (*end==' ' || *end=='\t') end++;
        if (end==cmd_line+7 || *end || id<=0 || id>INT32_MAX) printf("usage: migrate <job_id>\n");
        else {
            struct migrate_req_payload p={.job_id=(int32_t)id};
            pending_push(&migrate_pending, (int)id); // before sending, the listener prints the reply with it
            r=send_packet(server_fd, MSG_MIGRATE, &p, sizeof(p));
            if (r<0) pending_undo(&migrate_pending);
        }
    }
    else printf("unknown command, try nodes, submit, status, logs, cancel, migrate, crons or cancel-cron\n");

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
    if (r->ckpt_num>0) printf("  - Checkpoint: #%d (%u bytes, %ds ago)\n", r->ckpt_num, r->ckpt_size, r->ckpt_age_sec); // left out if it never checkpointed

    // a queued, waiting or lost job isn't on any worker right now, even if an old attempt was
    int on_worker=r->state!=JOB_QUEUED && r->state!=JOB_WAITING && r->state!=JOB_LOST && r->assigned_worker_id>0;
    if (on_worker) printf("[Job %d] Assigned to: Worker %d\n", r->job_id, r->assigned_worker_id);
    else printf("[Job %d] Assigned to: None\n", r->job_id);
}

// prints the crons reply as [CRON TABLE] ID | Interval | Runs | Owner | Command
void print_cron_table(const struct cron_list_resp_payload *r) {
    if (r->count<=0) {
        printf("[CRON TABLE] No active cron jobs.\n");
        return;
    }
    printf("[CRON TABLE]\n");
    printf("%-4s | %-8s | %-5s | %-12s | %s\n", "ID", "Interval", "Runs", "Owner", "Command"); // %-8s pads on the right so the | line up
    int n=r->count<MAX_CRON_TEMPLATES ? r->count : MAX_CRON_TEMPLATES; // never read past the array,whatever count says
    for (int i=0; i<n; i++) {
        const struct cron_entry_info *e=&r->entries[i];
        char every[16];
        snprintf(every, sizeof(every), "%ds", e->every_sec);
        printf("%-4d | %-8s | %-5d | %-12.*s | %.*s\n", e->cron_id, every, e->run_count,
               (int)sizeof(e->owner), e->owner, (int)sizeof(e->command), e->command);
    }
}

// prints the migrate reply, job_id comes from the request since the reply doesn't carry it
void print_migrate_reply(const struct migrate_resp_payload *r, int job_id) {
    if (!r->ok) printf("[Client] Error: %.*s\n", (int)sizeof(r->message), r->message); // "Job 4 is not RUNNING (cannot migrate)." etc
    else if (r->ckpt_num>0) printf("[Client] Migrating Job %d off Worker %d. It will resume from checkpoint #%d.\n", job_id, r->worker_id, r->ckpt_num);
    else printf("[Client] Migrating Job %d off Worker %d (no checkpoint yet).\n", job_id, r->worker_id);
}
