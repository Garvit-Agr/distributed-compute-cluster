#include<stdio.h>
#include<stdint.h>
#include<stddef.h>
#include<string.h>
#include"common.h"
#include"worker_ops.h"

// standard SHA-256 (FIPS 180-4), no OpenSSL so it builds the same on Linux and macOS

// rotate a 32-bit word right by n
#define ROTR(x,n) (((x)>>(n)) | ((x)<<(32-(n))))

// first 32 bits of the fractional parts of the square roots of the first 8 primes
static const uint32_t H_INIT[8]={
    0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19
};

// round constants, from the cube roots of the first 64 primes
static const uint32_t K[64]={
    0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
    0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
    0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
    0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
    0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
    0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
    0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
    0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2
};

// running state between update calls
struct sha256_ctx{
    uint32_t state[8];
    uint8_t block[64]; // partial block waiting for 64 bytes
    size_t block_len;
    uint64_t total_bits; // bits in full blocks already processed
};

// mixes one full 64-byte block into the state
static void sha256_transform(struct sha256_ctx *ctx,const uint8_t block[64]){
    uint32_t w[64];

    // 1. 64 bytes -> 16 big-endian words
    for(int i=0;i<16;i++){
        w[i]=((uint32_t)block[4*i]<<24) | ((uint32_t)block[4*i+1]<<16) |
             ((uint32_t)block[4*i+2]<<8) | (uint32_t)block[4*i+3];
    }

    // 2. stretch to 64 words
    for(int i=16;i<64;i++){
        uint32_t s0=ROTR(w[i-15],7)^ROTR(w[i-15],18)^(w[i-15]>>3);
        uint32_t s1=ROTR(w[i-2],17)^ROTR(w[i-2],19)^(w[i-2]>>10);
        w[i]=w[i-16]+s0+w[i-7]+s1;
    }

    // 3. working copies of the state
    uint32_t a=ctx->state[0],b=ctx->state[1],c=ctx->state[2],d=ctx->state[3];
    uint32_t e=ctx->state[4],f=ctx->state[5],g=ctx->state[6],h=ctx->state[7];

    // 4. 64 rounds, uint32_t math wraps mod 2^32 on its own
    for(int i=0;i<64;i++){
        uint32_t S1=ROTR(e,6)^ROTR(e,11)^ROTR(e,25);
        uint32_t ch=(e&f)^((~e)&g);
        uint32_t temp1=h+S1+ch+K[i]+w[i];
        uint32_t S0=ROTR(a,2)^ROTR(a,13)^ROTR(a,22);
        uint32_t maj=(a&b)^(a&c)^(b&c);
        uint32_t temp2=S0+maj;

        h=g;
        g=f;
        f=e;
        e=d+temp1;
        d=c;
        c=b;
        b=a;
        a=temp1+temp2;
    }

    // 5. add the result back into the state
    ctx->state[0]+=a;
    ctx->state[1]+=b;
    ctx->state[2]+=c;
    ctx->state[3]+=d;
    ctx->state[4]+=e;
    ctx->state[5]+=f;
    ctx->state[6]+=g;
    ctx->state[7]+=h;
}

static void sha256_init(struct sha256_ctx *ctx){
    memcpy(ctx->state,H_INIT,sizeof(H_INIT));
    ctx->block_len=0;
    ctx->total_bits=0;
}

// adds bytes, runs the transform every time a block fills up
static void sha256_update(struct sha256_ctx *ctx,const uint8_t *data,size_t len){
    for(size_t i=0;i<len;i++){
        ctx->block[ctx->block_len]=data[i];
        ctx->block_len++;
        if(ctx->block_len==64){
            sha256_transform(ctx,ctx->block);
            ctx->total_bits+=512;
            ctx->block_len=0;
        }
    }
}

// padding: 0x80, zeros, then the 64-bit big-endian bit length in the last 8 bytes
static void sha256_final(struct sha256_ctx *ctx,uint8_t digest[32]){
    ctx->total_bits+=(uint64_t)ctx->block_len*8;
    ctx->block[ctx->block_len]=0x80;
    ctx->block_len++;

    // no room left for the 8 length bytes, finish this block and start a fresh one
    if(ctx->block_len>56){
        memset(ctx->block+ctx->block_len,0,64-ctx->block_len);
        sha256_transform(ctx,ctx->block);
        ctx->block_len=0;
    }
    memset(ctx->block+ctx->block_len,0,56-ctx->block_len);

    for(int i=0;i<8;i++){
        ctx->block[56+i]=(uint8_t)(ctx->total_bits>>(56-8*i));
    }
    sha256_transform(ctx,ctx->block);

    // state words -> 32 big-endian bytes
    for(int i=0;i<8;i++){
        digest[4*i]=(uint8_t)(ctx->state[i]>>24);
        digest[4*i+1]=(uint8_t)(ctx->state[i]>>16);
        digest[4*i+2]=(uint8_t)(ctx->state[i]>>8);
        digest[4*i+3]=(uint8_t)ctx->state[i];
    }
}

// 32 bytes -> 64 lowercase hex chars + '\0'
static void format_digest_hex(const uint8_t digest[32],char *out_hex){
    for(int i=0;i<32;i++){
        snprintf(out_hex+2*i,3,"%02x",digest[i]);
    }
    out_hex[64]='\0';
}

// hash of a memory buffer, 0 ok, -1 bad args
int compute_buffer_sha256(const void *buf,size_t len,char *out_hex){
    if(out_hex==NULL || (buf==NULL && len>0)){
        return -1;
    }
    struct sha256_ctx ctx;
    uint8_t digest[32];

    sha256_init(&ctx);
    if(len>0){
        sha256_update(&ctx,(const uint8_t *)buf,len);
    }
    sha256_final(&ctx,digest);
    format_digest_hex(digest,out_hex);
    return 0;
}

// hash of a file read in 4 KB chunks, 0 ok, -1 can't open or read
int compute_file_sha256(const char *path,char *out_hex){
    if(path==NULL || out_hex==NULL){
        return -1;
    }
    FILE *fp=fopen(path,"rb");
    if(fp==NULL){
        return -1;
    }

    struct sha256_ctx ctx;
    uint8_t buf[4096];
    uint8_t digest[32];
    size_t n;

    sha256_init(&ctx);
    while((n=fread(buf,1,sizeof(buf),fp))>0){
        sha256_update(&ctx,buf,n);
    }

    int read_err=ferror(fp);
    fclose(fp);
    if(read_err!=0){
        return -1;
    }

    sha256_final(&ctx,digest);
    format_digest_hex(digest,out_hex);
    return 0;
}
