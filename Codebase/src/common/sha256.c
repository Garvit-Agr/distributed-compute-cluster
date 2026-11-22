#include<stdio.h>
#include<stdint.h>
#include<stddef.h>
#include<inttypes.h>
#include"common.h"
#include"worker_ops.h"

// stub until real SHA-256: 64-bit FNV-1a, same bytes give the same string
#define FNV_OFFSET 0xcbf29ce484222325ULL
#define FNV_PRIME 0x100000001b3ULL

// mixes len bytes into the running hash
static uint64_t fnv1a_update(uint64_t hash,const unsigned char *bytes,size_t len){
    for(size_t i=0;i<len;i++){
        hash^=bytes[i];
        hash*=FNV_PRIME;
    }
    return hash;
}

// 16 hex chars four times = 64 chars + '\0'
static void format_stub_hex(uint64_t hash,char *out_hex){
    snprintf(out_hex,SHA_HEX_LEN,"%016" PRIx64 "%016" PRIx64 "%016" PRIx64 "%016" PRIx64,hash,hash,hash,hash);
}

// hash of a memory buffer, 0 ok, -1 bad args
int compute_buffer_sha256(const void *buf,size_t len,char *out_hex){
    if(buf==NULL || out_hex==NULL){
        return -1;
    }
    uint64_t hash=fnv1a_update(FNV_OFFSET,(const unsigned char *)buf,len);
    format_stub_hex(hash,out_hex);
    return 0;
}

// hash of a file read in chunks, 0 ok, -1 can't read
int compute_file_sha256(const char *path,char *out_hex){
    if(path==NULL || out_hex==NULL){
        return -1;
    }
    FILE *f=fopen(path,"rb");
    if(f==NULL){
        return -1;
    }

    uint64_t hash=FNV_OFFSET;
    unsigned char buf[4096];
    size_t n;
    while((n=fread(buf,1,sizeof(buf),f))>0){
        hash=fnv1a_update(hash,buf,n);
    }

    int err=ferror(f);
    fclose(f);
    if(err!=0){
        return -1;
    }

    format_stub_hex(hash,out_hex);
    return 0;
}
