#include <stdio.h>
#include <stdarg.h>
#include <time.h>
#include <pthread.h>
#include "common.h"

// one lock so lines from different threads never mix
static pthread_mutex_t log_lock = PTHREAD_MUTEX_INITIALIZER;

// prints [HH:MM:SS] [TAG] message
void log_line(const char *tag, const char *fmt, ...)
{
    char time_buf[16];
    struct tm tm_now;
    time_t now = time(NULL);
    va_list args;

    // localtime_r since plain localtime shares one buffer across threads
    localtime_r(&now, &tm_now);
    strftime(time_buf, sizeof(time_buf), "%H:%M:%S", &tm_now);

    pthread_mutex_lock(&log_lock);

    printf("[%s] [%s] ", time_buf, tag);

    va_start(args, fmt);
    vprintf(fmt, args);
    va_end(args);

    printf("\n");
    fflush(stdout);

    pthread_mutex_unlock(&log_lock);
}
