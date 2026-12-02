#define _DEFAULT_SOURCE
#define _POSIX_C_SOURCE 200809L
#include "cache.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

//Portable SHA-256/SHA-1: no extra libraries or linker changes are required.
typedef struct {
    uint32_t h[8];
    unsigned char block[64];
    uint64_t bytes;
    size_t used;
    int sha1;
} cache_digest_t;

uint32_t cache_rotr(uint32_t x, unsigned n) {
    return (x >> n) | (x << (32 - n));
}

void cache_digest_block(cache_digest_t *d) {
    uint32_t w[80];
    for (int i=0; i<16; i++) {
        const unsigned char *p = d->block + 4*i;
        w[i] = ((uint32_t)p[0]<<24) | ((uint32_t)p[1]<<16) | ((uint32_t)p[2]<<8) | p[3];
    }
    uint32_t a=d->h[0], b=d->h[1], c=d->h[2], e=d->h[4];
    uint32_t f=d->h[5], g=d->h[6], h=d->h[7], v=d->h[3];

    if (d->sha1) {
        for (int i=16; i<80; i++) {
            uint32_t x = w[i-3] ^ w[i-8] ^ w[i-14] ^ w[i-16];
            w[i] = (x << 1) | (x >> 31);
        }
        for (int i=0; i<80; i++) {
            uint32_t fun, k;
            if (i<20) {
                fun=(b&c)|(~b&v);
                k=0x5a827999;
            } else if (i<40) {
                fun=b^c^v;
                k=0x6ed9eba1;
            } else if (i<60) {
                fun=(b&c)|(b&v)|(c&v);
                k=0x8f1bbcdc;
            } else {
                fun=b^c^v;
                k=0xca62c1d6;
            }
            uint32_t t=((a<<5)|(a>>27))+fun+e+k+w[i];
            e=v;
            v=c;
            c=(b<<30)|(b>>2);
            b=a;
            a=t;
        }
    } else {
        const uint32_t k[64] = {
            0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
            0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
            0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
            0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
            0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
            0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
            0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
            0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2
        };
        for (int i=16; i<64; i++) {
            uint32_t x=w[i-15], y=w[i-2];
            uint32_t s0=cache_rotr(x,7)^cache_rotr(x,18)^(x>>3);
            uint32_t s1=cache_rotr(y,17)^cache_rotr(y,19)^(y>>10);
            w[i]=w[i-16]+s0+w[i-7]+s1;
        }
        for (int i=0; i<64; i++) {
            uint32_t s1=cache_rotr(e,6)^cache_rotr(e,11)^cache_rotr(e,25);
            uint32_t t1=h+s1+((e&f)^(~e&g))+k[i]+w[i];
            uint32_t s0=cache_rotr(a,2)^cache_rotr(a,13)^cache_rotr(a,22);
            uint32_t t2=s0+((a&b)^(a&c)^(b&c));
            h=g;
            g=f;
            f=e;
            e=v+t1;
            v=c;
            c=b;
            b=a;
            a=t1+t2;
        }
    }
    d->h[0]+=a;
    d->h[1]+=b;
    d->h[2]+=c;
    d->h[3]+=v;
    d->h[4]+=e;
    if (!d->sha1) {
        d->h[5]+=f;
        d->h[6]+=g;
        d->h[7]+=h;
    }
}

void cache_digest_update(cache_digest_t *d, const unsigned char *data, size_t size) {
    d->bytes += size;
    while (size>0) {
        size_t n=64-d->used;
        if (n>size) n=size;
        memcpy(d->block+d->used, data, n);
        d->used+=n;
        data+=n;
        size-=n;
        if (d->used==64) {
            cache_digest_block(d);
            d->used=0;
        }
    }
}

int wcache_normalize_hash(const char *text, char out[CACHE_HASH_HEX_LEN + 1]) {
    size_t n = strlen(text);
    if (n!=40 && n!=64) return -1;
    for (size_t i=0; i<n; i++) {
        char ch=text[i];
        if (ch>='A' && ch<='F') ch=(char)(ch-'A'+'a');
        if (!((ch>='0' && ch<='9') || (ch>='a' && ch<='f'))) return -1;
        out[i]=ch;
    }

    out[n]='\0';
    return 0;
}

int wcache_verify_file(const char *path, const char *hash) {
    char expected[CACHE_HASH_HEX_LEN+1];
    if (wcache_normalize_hash(hash, expected)!=0) return -1;
    int fd=open(path, O_RDONLY|O_CLOEXEC|O_NOFOLLOW);
    if (fd<0) return -1;

    struct stat st;
    if (fstat(fd,&st)!=0 || !S_ISREG(st.st_mode)) {
        close(fd);
        return -1;
    }

    cache_digest_t d={0};
    d.sha1=strlen(expected)==40;
    const uint32_t initial[8]={0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19};
    memcpy(d.h,initial,sizeof(initial));
    if (d.sha1) {
        d.h[0]=0x67452301;
        d.h[1]=0xefcdab89;
        d.h[2]=0x98badcfe;
        d.h[3]=0x10325476;
        d.h[4]=0xc3d2e1f0;
    }
    unsigned char buffer[16384];

    while (1) {
        ssize_t n=read(fd,buffer,sizeof(buffer));
        if (n<0 && errno==EINTR) continue;
        if (n<0) {
            close(fd);
            return -1;
        }
        if (n==0) break;
        cache_digest_update(&d,buffer,(size_t)n);
    }
    close(fd);
    uint64_t bits=d.bytes*8;
    unsigned char byte=0x80;
    cache_digest_update(&d,&byte,1);
    byte=0;
    while (d.used!=56) cache_digest_update(&d,&byte,1);

    unsigned char tail[8];
    for (int i=0; i<8; i++) tail[7-i]=(unsigned char)(bits>>(8*i));
    cache_digest_update(&d,tail,sizeof(tail));
    char actual[CACHE_HASH_HEX_LEN+1];
    int words=d.sha1?5:8;
    for (int i=0; i<words; i++) snprintf(actual+8*i,9,"%08x",(unsigned)d.h[i]);
    if (strcmp(actual,expected)!=0) {
        errno=EBADMSG;
        return -1;
    }

    return 0;
}

int cache_copy_fd(const char *source, int destination) {
    int fd=open(source,O_RDONLY|O_CLOEXEC|O_NOFOLLOW);
    if (fd<0) return -1;
    struct stat st;
    if (fstat(fd,&st)!=0 || !S_ISREG(st.st_mode)) {
        close(fd);
        return -1;
    }
    char buffer[16384];
    int result=0;

    while (1) {
        ssize_t n=read(fd,buffer,sizeof(buffer));
        if (n<0 && errno==EINTR) continue;

        if (n<0) {
            result=-1;
            break;
        }
        if (n==0) break;
        size_t offset=0;
        while (offset<(size_t)n) {
            ssize_t written=write(destination,buffer+offset,(size_t)n-offset);
            if (written<0 && errno==EINTR) continue;
            if (written<=0) {
                result=-1;
                break;
            }
            offset+=(size_t)written;
        }
        if (result!=0) break;
    }
    close(fd);
    return result;
}

int wcache_copy_binary(const char *source, const char *destination, const char *hash) {
    int fd=open(destination,O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0600);
    if (fd<0) return -1;
    int result=cache_copy_fd(source,fd);
    if (close(fd)!=0) result=-1;
    if (result==0 && wcache_verify_file(destination,hash)!=0) result=-1;
    if (result==0 && chmod(destination,0700)!=0) result=-1;
    if (result!=0) unlink(destination);
    return result;
}

//All helpers below ending in _locked require c->lock.
int cache_find_locked(worker_cache_t *c, const char *hash) {
    for (int i=0; i<c->count; i++) {
        if (c->entries[i].in_use && strcmp(c->entries[i].hash,hash)==0) return i;
    }
    return -1;
}

void cache_missing_locked(worker_cache_t *c, cache_entry_t *e) {
    if (e->present) {
        c->cur_bytes-=e->size_bytes;
        c->dirty=1;
    }
    e->present=0;
    e->size_bytes=0;
    if (e->active_jobs==0) memset(e,0,sizeof(*e));
}

int cache_valid_locked(worker_cache_t *c, cache_entry_t *e) {
    struct stat st;
    if (!e->present) return 0;
    if (lstat(e->filepath,&st)!=0 || !S_ISREG(st.st_mode) || st.st_size<0 || (uint64_t)st.st_size!=e->size_bytes || access(e->filepath,R_OK)!=0) {
        cache_missing_locked(c,e);
        return 0;
    }

    return 1;
}

int cache_victim_locked(worker_cache_t *c, const char *protected_hash) {
    int victim=-1;
    for (int i=0; i<c->count; i++) {
        cache_entry_t *e=&c->entries[i];
        if (!e->in_use || !e->present || e->active_jobs>0) continue;
        if (protected_hash && strcmp(e->hash,protected_hash)==0) continue;
        if (victim<0 || e->lru_seq<c->entries[victim].lru_seq) victim=i;
    }

    return victim;
}

int cache_remove_locked(worker_cache_t *c, int slot) {
    cache_entry_t *e=&c->entries[slot];
    if (unlink(e->filepath)!=0 && errno!=ENOENT) return -1;
    c->cur_bytes-=e->size_bytes;
    memset(e,0,sizeof(*e));
    c->dirty=1;

    return 0;
}

int evict_lru_locked(worker_cache_t *c, const char *protected_hash) {
    int evicted=0;

    while (c->cur_bytes>c->max_bytes) {
        int victim=cache_victim_locked(c,protected_hash);
        //Pinned files stay protected. Release retries trimming when a job ends.
        if (victim<0) break;
        if (cache_remove_locked(c,victim)!=0) return -1;
        evicted=1;
    }
    return evicted;
}

int cache_slot_locked(worker_cache_t *c, int *did_evict) {
    for (int i=0; i<c->count; i++) {
        if (!c->entries[i].in_use) return i;
    }
    if (c->count<CACHE_MAX_ENTRIES) return c->count++;
    int victim=cache_victim_locked(c,NULL);
    if (victim<0 || cache_remove_locked(c,victim)!=0) return -1;

    *did_evict=1;
    return victim;
}

void cache_touch_locked(worker_cache_t *c, cache_entry_t *e) {
    e->last_used=time(NULL);
    e->lru_seq=++c->clock;
    //Persist recency for the next startup scan; the sequence resolves fast ties now.
    (void)utimensat(AT_FDCWD,e->filepath,NULL,0);
}

int wcache_init(worker_cache_t *c) {
    memset(c,0,sizeof(*c));
    if (pthread_mutex_init(&c->lock,NULL)!=0) return -1;
    const char *dir=getenv("OSN_CACHE_DIR");
    if (!dir || !*dir) dir="cache";
    int n;

    if (dir[0]=='/') {
        n=snprintf(c->dir_path,sizeof(c->dir_path),"%s",dir);
    } else {
        char cwd[PATH_MAX];
        if (!getcwd(cwd,sizeof(cwd))) goto failed;
        n=snprintf(c->dir_path,sizeof(c->dir_path),"%s/%s",cwd,dir);
    }
    if (n<0 || (size_t)n>=sizeof(c->dir_path)) goto failed;
    c->max_bytes=512ULL*1048576ULL;
    const char *text=getenv("OSN_CACHE_SIZE_MB");

    if (text && *text) {
        char *end;
        errno=0;
        if (*text=='-') goto failed;
        unsigned long long mb=strtoull(text,&end,10);
        if (errno || end==text || *end || mb==0 || mb>UINT64_MAX/1048576ULL) goto failed;
        c->max_bytes=(uint64_t)mb*1048576ULL;
    }
    char path[sizeof(c->dir_path)];
    strcpy(path,c->dir_path);

    for (char *p=path+1; *p; p++) {
        if (*p!='/') continue;
        *p='\0';
        if (mkdir(path,0700)!=0 && errno!=EEXIST) goto failed;
        *p='/';
    }
    if (mkdir(path,0700)!=0 && errno!=EEXIST) goto failed;
    if (wcache_scan_dir(c)!=0) goto failed;
    return 0;
failed:
    pthread_mutex_destroy(&c->lock);
    return -1;
}

void wcache_destroy(worker_cache_t *c) {
    pthread_mutex_destroy(&c->lock);
}

int wcache_scan_dir(worker_cache_t *c) {
    pthread_mutex_lock(&c->lock);
    for (int i=0; i<c->count; i++) {
        if (c->entries[i].active_jobs>0) {
            pthread_mutex_unlock(&c->lock);
            errno=EBUSY;
            return -1;
        }
    }
    DIR *d=opendir(c->dir_path);
    if (!d) {
        pthread_mutex_unlock(&c->lock);
        return -1;
    }

    memset(c->entries,0,sizeof(c->entries));
    c->count=0;
    c->cur_bytes=0;
    c->clock=0;
    c->dirty=1;

    int result=0;

    while (1) {
        errno=0;
        struct dirent *ent=readdir(d);

        if (!ent) {
            if (errno) result=-1;
            break;
        }

        if (ent->d_name[0]=='.') continue;
        char *sep=strrchr(ent->d_name,'_');
        if (!sep || sep==ent->d_name || (size_t)(sep-ent->d_name)>=CACHE_NAME_MAX) continue;
        char hash[CACHE_HASH_HEX_LEN+1],path[512];
        if (wcache_normalize_hash(sep+1,hash)!=0) continue;
        int n=snprintf(path,sizeof(path),"%s/%s",c->dir_path,ent->d_name);
        if (n<0 || (size_t)n>=sizeof(path)) continue;

        struct stat st;
        if (lstat(path,&st)!=0 || !S_ISREG(st.st_mode) || st.st_size<0 || wcache_verify_file(path,hash)!=0) continue;
        if (cache_find_locked(c,hash)>=0) {
            if (unlink(path)!=0) {
                result=-1;
                break;
            }
            continue;
        }

        int ignored=0;
        int slot=cache_slot_locked(c,&ignored);
        if (slot<0) {
            result=-1;
            break;
        }
        cache_entry_t *e=&c->entries[slot];
        size_t len=(size_t)(sep-ent->d_name);
        memcpy(e->basename,ent->d_name,len);
        e->basename[len]='\0';
        strcpy(e->hash,hash);
        strcpy(e->filepath,path);
        e->size_bytes=(uint64_t)st.st_size;
        e->last_used=st.st_mtime;

#ifdef __APPLE__
        e->lru_seq=(uint64_t)st.st_mtimespec.tv_sec*1000000000ULL+(uint64_t)st.st_mtimespec.tv_nsec;
#else
        e->lru_seq=(uint64_t)st.st_mtim.tv_sec*1000000000ULL+(uint64_t)st.st_mtim.tv_nsec;
#endif

        if (e->lru_seq>c->clock) c->clock=e->lru_seq;

        e->in_use=1;
        e->present=1;
        c->cur_bytes+=e->size_bytes;
    }

    if (closedir(d)!=0) result=-1;
    if (result==0 && evict_lru_locked(c,NULL)<0) result=-1;

    pthread_mutex_unlock(&c->lock);
    return result;
}

int wcache_acquire(worker_cache_t *c, const char *hash, char *out_path, size_t out_len) {
    char key[CACHE_HASH_HEX_LEN+1];
    if (wcache_normalize_hash(hash,key)!=0) return -1;

    pthread_mutex_lock(&c->lock);

    int slot=cache_find_locked(c,key);

    if (slot<0 || !cache_valid_locked(c,&c->entries[slot])) {
        pthread_mutex_unlock(&c->lock);
        return -1;
    }

    cache_entry_t *e=&c->entries[slot];

    if (strlen(e->filepath)>=out_len) {
        pthread_mutex_unlock(&c->lock);
        return -1;
    }

    strcpy(out_path,e->filepath);
    e->active_jobs++;
    cache_touch_locked(c,e);

    pthread_mutex_unlock(&c->lock);
    return 0;
}

void wcache_release(worker_cache_t *c, const char *hash) {
    pthread_mutex_lock(&c->lock);

    int slot=cache_find_locked(c,hash);

    if (slot>=0) {
        cache_entry_t *e=&c->entries[slot];

        if (e->active_jobs>0) e->active_jobs--;

        if (!e->present && e->active_jobs==0) {
            (void)unlink(e->filepath);
            memset(e,0,sizeof(*e));
        }

        (void)evict_lru_locked(c,NULL);
    }

    pthread_mutex_unlock(&c->lock);
}

void wcache_invalidate(worker_cache_t *c, const char *hash) {
    pthread_mutex_lock(&c->lock);

    int slot=cache_find_locked(c,hash);

    if (slot>=0) {
        cache_entry_t *e=&c->entries[slot];

        if (e->active_jobs==0) (void)unlink(e->filepath);
        cache_missing_locked(c,e);
    }

    pthread_mutex_unlock(&c->lock);
}

int wcache_put_and_acquire(worker_cache_t *c, const char *basename, const char *hash, const char *source, uint64_t size_bytes, char *out_path, size_t out_len, int *did_evict) {
    char key[CACHE_HASH_HEX_LEN+1];

    if (!did_evict || wcache_normalize_hash(hash,key)!=0) return -1;
    *did_evict=0;

    pthread_mutex_lock(&c->lock);

    int slot=cache_find_locked(c,key);
    int fresh=slot<0;

    if (fresh) slot=cache_slot_locked(c,did_evict);

    if (slot<0) {
        pthread_mutex_unlock(&c->lock);
        return -1;
    }

    cache_entry_t *e=&c->entries[slot];
    char name[CACHE_NAME_MAX],path[512],temp[512];

    size_t used=0;

    for (const char *p=basename; *p && used+1<sizeof(name); p++) {
        char ch=*p;
        name[used++]=((ch>='A'&&ch<='Z')||(ch>='a'&&ch<='z')||(ch>='0'&&ch<='9')||ch=='_'||ch=='-'||ch=='.')?ch:'_';
    }

    if (!used) name[used++]='p';
    name[used]='\0';

    int n;

    if (!fresh) n=snprintf(path,sizeof(path),"%s",e->filepath);
    else n=snprintf(path,sizeof(path),"%s/%s_%s",c->dir_path,name,key);

    if (n<0 || (size_t)n>=sizeof(path) || strlen(path)>=out_len) goto failed;

    n=snprintf(temp,sizeof(temp),"%s/.incoming-XXXXXX",c->dir_path);
    if (n<0 || (size_t)n>=sizeof(temp)) goto failed;

    int fd=mkstemp(temp);
    if (fd<0) goto failed;

    (void)fcntl(fd,F_SETFD,FD_CLOEXEC);

    int result=cache_copy_fd(source,fd);
    struct stat st;

    if (fstat(fd,&st)!=0 || st.st_size<0 || (uint64_t)st.st_size!=size_bytes) result=-1;
    if (close(fd)!=0) result=-1;
    if (result==0 && wcache_verify_file(temp,key)!=0) result=-1;
    if (result==0 && rename(temp,path)!=0) result=-1;

    if (result!=0) {
        unlink(temp);
        goto failed;
    }

    if (!fresh && e->present) c->cur_bytes-=e->size_bytes;
    if (fresh) memset(e,0,sizeof(*e));

    strcpy(e->basename,name);
    strcpy(e->hash,key);
    strcpy(e->filepath,path);

    e->size_bytes=size_bytes;
    e->in_use=1;
    e->present=1;
    e->active_jobs++;

    c->cur_bytes+=size_bytes;
    c->dirty=1;

    cache_touch_locked(c,e);
    result=evict_lru_locked(c,key);
    if (result<0) {
        e->active_jobs--;
        pthread_mutex_unlock(&c->lock);
        return -1;
    }
    if (result>0) *did_evict=1;
    strcpy(out_path,path);

    pthread_mutex_unlock(&c->lock);
    return 0;

failed:
    pthread_mutex_unlock(&c->lock);
    return -1;
}

int wcache_get_hashes(worker_cache_t *c, char out_hashes[][CACHE_HASH_HEX_LEN+1], int max_out) {
    pthread_mutex_lock(&c->lock);
    int n=0;
    for (int i=0; i<c->count; i++) {
        cache_entry_t *e=&c->entries[i];
        if (!e->in_use || !cache_valid_locked(c,e)) continue;
        if (n>=max_out) {
            pthread_mutex_unlock(&c->lock);
            return -1;
        }
        strcpy(out_hashes[n++],e->hash);
    }

    c->dirty=0;
    pthread_mutex_unlock(&c->lock);
    return n;
}

int wcache_needs_sync(worker_cache_t *c) {
    pthread_mutex_lock(&c->lock);
    int dirty=c->dirty;
    pthread_mutex_unlock(&c->lock);
    return dirty;
}