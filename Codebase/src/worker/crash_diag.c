#include "worker_ops.h"

// stub: writes an empty string as the reason
void format_crash_diagnosis(int wait_status, int kill_reason, int time_limit_sec,
                            int ram_limit_mb, char *out, size_t len)
{
    (void)wait_status;
    (void)kill_reason;
    (void)time_limit_sec;
    (void)ram_limit_mb;

    if (len > 0)
        out[0] = '\0';
}
