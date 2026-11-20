#include<stdio.h>
#include<stdlib.h>
#include<string.h>
#include<unistd.h>
#include"worker_ops.h"
#ifdef __APPLE__
#include<libproc.h>
#include<mach/mach_time.h>
#endif

// 1 minute load average as a 0-100 percent of all cores
double get_worker_cpu_load_pct(int total_cores){
    if(total_cores<=0){
        return 0.0;
    }
    double loadavg[1];
    if(getloadavg(loadavg,1)<1){
        return 0.0;
    }
    double pct=(loadavg[0]/total_cores)*100.0;
    if(pct>100.0){
        pct=100.0;
    }
    if(pct<0.0){
        pct=0.0;
    }
    return pct;
}

#if defined(__linux__)
// live ram (MB), page faults and cpu time (ms) of a running process, -1 if it is gone
int get_process_telemetry(pid_t pid,uint64_t *rss_mb,uint64_t *page_faults,uint64_t *cpu_ms){
    char path[64];
    unsigned long total_pages,resident_pages;

    // statm: total pages then resident pages
    snprintf(path,sizeof(path),"/proc/%d/statm",(int)pid);
    FILE *fp=fopen(path,"r");
    if(fp==NULL){
        return -1;
    }
    int n=fscanf(fp,"%lu %lu",&total_pages,&resident_pages);
    fclose(fp);
    if(n!=2){
        return -1;
    }
    uint64_t ram=((uint64_t)resident_pages*(uint64_t)sysconf(_SC_PAGESIZE))/(1024*1024);

    // stat: one line, the name in () can hold spaces so start after the last ')'
    char buf[1024];
    snprintf(path,sizeof(path),"/proc/%d/stat",(int)pid);
    fp=fopen(path,"r");
    if(fp==NULL){
        return -1;
    }
    if(fgets(buf,sizeof(buf),fp)==NULL){
        fclose(fp);
        return -1;
    }
    fclose(fp);
    char *p=strrchr(buf,')');
    if(p==NULL){
        return -1;
    }

    // fields 3-15: skip state..flags, keep minflt, majflt, utime, stime
    unsigned long minflt,majflt,utime,stime;
    n=sscanf(p+2,"%*c %*d %*d %*d %*d %*d %*u %lu %*u %lu %*u %lu %lu",&minflt,&majflt,&utime,&stime);
    if(n!=4){
        return -1;
    }

    // multiply by 1000 before dividing so short cpu times don't round to 0
    long ticks=sysconf(_SC_CLK_TCK);
    if(rss_mb!=NULL){
        *rss_mb=ram;
    }
    if(page_faults!=NULL){
        *page_faults=(uint64_t)minflt+majflt;
    }
    if(cpu_ms!=NULL){
        *cpu_ms=ticks>0 ? ((uint64_t)(utime+stime)*1000)/ticks : 0;
    }
    return 0;
}
#elif defined(__APPLE__)
// macOS has no /proc, ask the kernel with proc_pidinfo instead
int get_process_telemetry(pid_t pid,uint64_t *rss_mb,uint64_t *page_faults,uint64_t *cpu_ms){
    struct proc_taskinfo ti;
    int n=proc_pidinfo(pid,PROC_PIDTASKINFO,0,&ti,(int)sizeof(ti));
    if(n<(int)sizeof(ti)){
        return -1;
    }

    // cpu times are mach ticks, timebase turns them into ns (1/1 on intel, 125/3 on apple silicon)
    mach_timebase_info_data_t tb;
    mach_timebase_info(&tb);
    uint64_t cpu_ns=(ti.pti_total_user+ti.pti_total_system)*tb.numer/tb.denom;

    if(rss_mb!=NULL){
        *rss_mb=ti.pti_resident_size/(1024ULL*1024ULL);
    }
    if(page_faults!=NULL){
        *page_faults=(uint64_t)ti.pti_faults;
    }
    if(cpu_ms!=NULL){
        *cpu_ms=cpu_ns/1000000ULL;
    }
    return 0;
}
#else
int get_process_telemetry(pid_t pid,uint64_t *rss_mb,uint64_t *page_faults,uint64_t *cpu_ms){
    (void)pid;
    (void)rss_mb;
    (void)page_faults;
    (void)cpu_ms;
    return -1;
}
#endif
