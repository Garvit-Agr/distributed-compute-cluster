#ifndef CLIENT_OPS_H
#define CLIENT_OPS_H

// 1 if it's 1 to 31 chars of letters, digits, _ - or . else 0
int validate_username(const char *username);

extern volatile int logs_job; // job id of the latest logs request, ctrl+c sets it to -1 so the listener drops the rest of the stream

// log output is on screen with no client> after it: 0 no, 1 at a line start, 2 in the middle of a line
extern volatile int logs_mid;

// migrate replies don't carry the job id, but they come back in the order we sent the requests
// so commands.c pushes the id before sending and the listener pops the oldest one when the reply comes
struct pending_ids {
    int ids[32];
    int head, count;
};
extern struct pending_ids migrate_pending;
void pending_push(struct pending_ids *q, int id);
int pending_pop(struct pending_ids *q); // oldest id, 0 if nothing is pending
void pending_undo(struct pending_ids *q); // drops the newest one, for a request that never got sent
void pending_clear(struct pending_ids *q);

// prints msg on stderr and exits
void die(char *msg);

// prints [Event] lines as they come, even while the user sits at client>
// if the scheduler drops it finds it again (discovery, else fallback_ip:fallback_port), logs in as username and stores the new socket in *fd_ptr
void start_event_listener_thread(volatile int *fd_ptr, const char *username, int discovery_port, const char *fallback_ip, int fallback_port);

void handle_user_command(const char *cmd_line, int server_fd);

// defined in protocol.h
struct job_submit_payload;
struct status_resp_payload;
struct cron_list_resp_payload;
struct migrate_resp_payload;

// fills out from "submit <binary> -cores n -ram MB -time s -prio 1-3 [-gpu n] [-depends-on 1,g3] [-group n] [-preemptible] [-every s]"
// 0 ok, -1 bad input, -2 -every with -depends-on
int parse_submit_command(const char *cmd_line, struct job_submit_payload *out);

// prints a status reply, live ram/faults/cpu while running, peak ram once done, plus retries and fail reason
void print_status_reply(const struct status_resp_payload *r);

// prints the crons reply as [CRON TABLE] ID | Interval | Runs | Owner | Command
void print_cron_table(const struct cron_list_resp_payload *r);

// prints the migrate reply, job_id comes from the request since the reply doesn't carry it
void print_migrate_reply(const struct migrate_resp_payload *r, int job_id);

#endif
