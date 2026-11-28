#include<stdio.h>
#include<string.h>
#include<signal.h>
#include<sys/wait.h>
#include"worker_ops.h"

// turns how a job ended into a plain-English reason, "" if it succeeded
void format_crash_diagnosis(int wait_status,int kill_reason,int time_limit_sec,int ram_limit_mb,char *out,size_t len){
    if(out==NULL || len==0){
        return;
    }
    out[0]='\0';

    // we killed it ourselves, so we already know why
    switch(kill_reason){
        case KILL_TIMEOUT:
            snprintf(out,len,"Wall-clock timeout exceeded (%ds limit)",time_limit_sec);
            return;
        case KILL_CANCELLED:
            snprintf(out,len,"Cancelled by user");
            return;
        case KILL_MEMORY:
            snprintf(out,len,"Memory limit exceeded (%dMB)",ram_limit_mb);
            return;
        case KILL_PREEMPTED:
            snprintf(out,len,"Preempted to make room for a priority 1 job");
            return;
        case KILL_MIGRATED:
            snprintf(out,len,"Stopped for live migration");
            return;
        default:
            break;
    }

    // exited on its own
    if(WIFEXITED(wait_status)){
        int code=WEXITSTATUS(wait_status);
        if(code==0){
            return;
        }
        if(code==127){
            snprintf(out,len,"Exited with code 127 (command not found)");
        }else{
            snprintf(out,len,"Exited with code %d",code);
        }
        return;
    }

    // killed by a signal from the OS
    if(WIFSIGNALED(wait_status)){
        int sig=WTERMSIG(wait_status);
        switch(sig){
            case SIGSEGV:
                snprintf(out,len,"Terminated by signal %d (SIGSEGV - Segmentation Fault)",sig);
                break;
            case SIGFPE:
                snprintf(out,len,"Terminated by signal %d (SIGFPE - Floating Point Exception)",sig);
                break;
            case SIGABRT:
                snprintf(out,len,"Terminated by signal %d (SIGABRT - Aborted)",sig);
                break;
            case SIGXCPU:
                snprintf(out,len,"Wall-clock timeout exceeded (%ds limit)",time_limit_sec);
                break;
            default:{
                const char *desc=strsignal(sig);
                if(desc==NULL){
                    desc="Unknown signal";
                }
                snprintf(out,len,"Terminated by signal %d (%s)",sig,desc);
                break;
            }
        }
    }
}
