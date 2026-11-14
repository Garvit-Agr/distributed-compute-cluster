#ifndef CLIENT_OPS_H
#define CLIENT_OPS_H

// 1 if it's 1 to 31 chars of letters, digits, _ - or . else 0
int validate_username(const char *username);

extern volatile int logs_job; // job id of the latest logs request, set in commands.c and used for the footer, ctrl+c sets it to -1

// prints msg on stderr and exits
void die(char *msg);

// prints [Event] lines as they come, even while the user sits at client>
void start_event_listener_thread(int server_fd);

void handle_user_command(const char *cmd_line, int server_fd);

// defined in protocol.h
struct job_submit_payload;

// fills out from "submit <binary> -cores n -ram MB -time s -prio 1-3 [-gpu n]", 0 ok, -1 bad input
int parse_submit_command(const char *cmd_line, struct job_submit_payload *out);

#endif
