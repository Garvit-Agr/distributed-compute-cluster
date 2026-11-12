#include "worker_info.h"

// stubs for now, real table comes later

void worker_table_init(void)
{
}

int worker_register(int socket_fd,int cores,int ram_mb,int gpus)
{
    (void)socket_fd; (void)cores; (void)ram_mb; (void)gpus;
    return 1001;
}

void worker_mark_disconnected(int worker_id)
{
    (void)worker_id;
}

int worker_find_match(int cores,int ram_mb,int gpus,struct worker_node *out)
{
    (void)cores; (void)ram_mb; (void)gpus; (void)out;
    return -1;
}

int worker_allocate_resources(int worker_id,int cores,int ram_mb,int gpus)
{
    (void)worker_id; (void)cores; (void)ram_mb; (void)gpus;
    return 0;
}

void worker_release_resources(int worker_id,int cores,int ram_mb,int gpus)
{
    (void)worker_id; (void)cores; (void)ram_mb; (void)gpus;
}

int worker_format_nodes_table(char *buf,size_t len)
{
    if (len > 0)
        buf[0] = '\0';
    return 0;
}
