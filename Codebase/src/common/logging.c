#include <stdarg.h>
#include "common.h"

// prints [HH:MM:SS] [TAG] message
void log_line(const char *tag, const char *fmt, ...)
{
    time_t now = time(NULL);
    struct tm tm_now;
    va_list args;

    localtime_r(&now, &tm_now);
    printf("[%02d:%02d:%02d] [%s] ", tm_now.tm_hour, tm_now.tm_min, tm_now.tm_sec, tag);

    va_start(args, fmt);
    vprintf(fmt, args);
    va_end(args);

    printf("\n");
    fflush(stdout);
}
