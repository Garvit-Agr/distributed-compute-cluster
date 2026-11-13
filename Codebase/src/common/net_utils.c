#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/stat.h>

#include "protocol.h"

// one packet at a time, so log chunks and reports from different threads never mix on a socket
static pthread_mutex_t send_lock=PTHREAD_MUTEX_INITIALIZER;

// keeps sending till every byte is out, a signal interrupt just retries
int send_all(int fd, const void *buf, size_t len) {
    const char *p=buf;
    size_t left=len;

    while (left>0) {
        // send returns how many bytes it took (can be less than left), -1 on error, last arg 0 = no flags
        ssize_t n=send(fd, p, left, 0);
        if (n<0 && errno==EINTR) continue; // a signal cut it short, just try again
        if (n<=0) return -1;
        p+=n;
        left-=n;
    }
    return 0;
}

// keeps reading till len bytes are in, 0 bytes back means the peer closed
int recv_all(int fd, void *buf, size_t len) {
    char *p=buf;
    size_t left=len;

    while (left>0) {
        // recv returns bytes read, 0 if the peer closed, -1 on error
        ssize_t n=recv(fd, p, left, 0);
        if (n<0 && errno==EINTR) continue;
        if (n<=0) return -1;
        p+=n;
        left-=n;
    }
    return 0;
}

// only the 3 header fields go through htonl, the payload is sent as it is
int send_packet(int fd, uint32_t type, const void *payload, uint32_t len) {
    struct msg_header hdr;
    // htonl puts a 32 bit int in network (big endian) byte order so mac and linux read it the same
    hdr.magic=htonl(MSG_MAGIC);
    hdr.type=htonl(type);
    hdr.payload_len=htonl(len);

    int ret=0;
    pthread_mutex_lock(&send_lock);
    if (send_all(fd, &hdr, sizeof(hdr))<0) ret=-1;
    else if (len>0 && send_all(fd, payload, len)<0) ret=-1;
    pthread_mutex_unlock(&send_lock); // unlocked on the failure path too
    return ret;
}

// caller frees *payload, it has one extra 0 byte so text payloads are safe strings
int recv_packet(int fd, struct msg_header *hdr, void **payload) {
    *payload=NULL;
    if (recv_all(fd, hdr, sizeof(*hdr))<0) return -1;
    hdr->magic=ntohl(hdr->magic); // ntohl undoes htonl, network order back to ours
    hdr->type=ntohl(hdr->type);
    hdr->payload_len=ntohl(hdr->payload_len);
    if (hdr->magic!=MSG_MAGIC) return -1;
    if (hdr->payload_len==0) return 0;

    char *buf=malloc(hdr->payload_len+1); // +1 for the 0 byte at the end
    if (!buf) return -1;
    if (recv_all(fd, buf, hdr->payload_len)<0) {
        free(buf);
        return -1;
    }
    buf[hdr->payload_len]=0;
    *payload=buf;
    return 0;
}

// whole file into a malloc'd buffer, caller frees it
int read_binary_file(const char *path, char **buf_out, uint32_t *size_out) {
    struct stat st; // stat gives the size without seeking around
    if (stat(path, &st)<0 || !S_ISREG(st.st_mode)) return -1; // a directory can't be sent
    if (st.st_size>UINT32_MAX) return -1; // size_out is only 32 bit

    FILE *fp=fopen(path, "rb"); // "rb" = read as raw bytes, no text translation
    if (!fp) return -1;

    char *buf=malloc(st.st_size+1); // +1 so malloc never gets 0
    if (!buf) {
        fclose(fp);
        return -1;
    }
    // fread(buf, 1, n, fp) reads n items of 1 byte and returns how many it got, anything short is an error
    if (fread(buf, 1, st.st_size, fp)!=(size_t)st.st_size) {
        free(buf);
        fclose(fp);
        return -1;
    }
    fclose(fp);

    *buf_out=buf;
    *size_out=st.st_size;
    return 0;
}

// ls and python3 have no slash, ./a.out and /bin/ls do
int is_path_command(const char *name) {
    return strchr(name, '/')==NULL; // strchr gives NULL when there is no slash in the string
}
