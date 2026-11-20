#include<stdio.h>
#include<stdlib.h>
#include<string.h>
#include<unistd.h>
#include"worker_ops.h"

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

#ifdef __linux__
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
#else
int get_process_telemetry(pid_t pid,uint64_t *rss_mb,uint64_t *page_faults,uint64_t *cpu_ms){
    (void)pid;
    (void)rss_mb;
    (void)page_faults;
    (void)cpu_ms;
    return -1;
}
#endif
