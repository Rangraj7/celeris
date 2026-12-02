#define _POSIX_C_SOURCE 200809L
#include "msg.h"
#include <string.h>
#include <stdarg.h>
#include <pthread.h>
#include <errno.h>
#include <time.h>
#include <signal.h>
#include <sys/stat.h>
#include <math.h>
#include "utils.h"
#include "./udp.h"
#include "./tcp.h"
#include "./sha256.h"
#include "./worker.h"
#include "./worker_vector.h"
#include "./client.h"
#include "./client_vector.h"
#include "./job_table.h"
#include "./job_queue.h"
#include "./cron_table.h"

// lock order: {queue->mut | cs->mut | ws->mut} -> job_table->mut -> worker_vec_mut -> {cs->ref_mut | ws->ref_mut}
// client_vec_mut, sched_mut, and cron_table->mut are never held together with the above (client_vec_mut -> cs->ref_mut only)

#define HEARTBEAT_INTERVAL_SEC 2.0
#define HEARTBEAT_GRACE_SEC    0.5
#define HEARTBEAT_SUSPECT_SEC  (HEARTBEAT_INTERVAL_SEC + HEARTBEAT_GRACE_SEC)
#define HEARTBEAT_DEAD_MISSES  3
#define HEARTBEAT_DEAD_SEC     (HEARTBEAT_INTERVAL_SEC * HEARTBEAT_DEAD_MISSES + HEARTBEAT_GRACE_SEC)

int disc_port = 9999;
int port;
int algo; // 0 = fifo, 1 = priority
int disc_sock;
int sock;
pthread_t disc_thr, sched_thr, hb_thr, cron_thr;
WorkerVector *worker_vec;
ClientVector *client_vec;
JobTable *job_table = NULL;
JobQueue *queue = NULL;
CronTable *cron_table = NULL;
pthread_mutex_t worker_vec_mut, client_vec_mut, sched_mut;
pthread_cond_t sched_cond;

typedef struct {
    int worker_id;
    WorkerSock *sock;
    msg_reader_t reader;
} worker_args_t;

typedef struct {
    int client_id;
    char user[256];
    ClientSock *sock;
    msg_reader_t reader;
} client_args_t;

typedef struct {
    int job_id;
    int attempts;
    int perm_failed;
    char user[256];
    ClientSock **log_subs;
    size_t log_sub_count;
} RescuedJob;

typedef struct {
    Job job;
    int has_depends_on;
    char depends_on[512];
    int has_group;
    int group_id;
    int preemptible;
    int has_every;
    int every_sec;
} SubmitRequest;

typedef struct {
    int job_id;
    int eff_prio;
} SchedCandidate;

typedef struct {
    int job_id;
    char user[256];
} PreemptedVictim;

typedef struct {
    WorkerSock *ws;
    int worker_id;
    JobDispatch dispatch;
    int eff_prio;
    char reason[256];
    PreemptedVictim *victims;
    size_t victim_count;
} PendingDispatch;

typedef struct {
    WorkerSock *ws;
    int worker_id;
    JobDispatch dispatch;
} CacheMissResendArgs;

typedef struct {
    int skipped_job_id;
    int favored_job_id;
    char skipped_user[256];
    char favored_user[256];
} QuotaSkip;

typedef struct {
    int job_id;
    char user[256];
} UnlockedJob;

typedef struct {
    int job_id;
    int failed_dep_id;
    char user[256];
    ClientSock **log_subs;
    size_t log_sub_count;
} CascadedCancel;

static QuotaSkip *prev_quota_skips = NULL;
static size_t prev_quota_skip_count = 0;

void* discovery_thread(void* arg);
void* handle_connection(void* arg);
void* handle_worker(void* arg);
void* handle_client(void* arg);
void* scheduler_thread(void* arg);
void* heartbeat_thread(void* arg);
void* cron_thread(void* arg);
void* cache_miss_resend_thread(void* arg);
void wakeup_scheduler(void);
void run_schedule_pass(void);
void send_job_to_worker(WorkerSock *ws, int worker_id, JobDispatch job,
                        const PreemptedVictim *victims, size_t victim_count,
                        int force_send, int notify_running);
void send_to_user(const char *user, const char *fmt, ...);
void send_log_chunk_to_subs(ClientSock **subs, size_t count, int job_id, const char *data, size_t len);
void send_log_end_to_subs(ClientSock **subs, size_t count, int job_id, JobState state);
int handle_follow_request(ClientSock *cs, int client_id, const char *user, int job_id);
void release_worker_resources(int worker_id, JobDispatch job);
void release_preemption_holds(int holder_job_id);
void check_worker_heartbeats(void);
void check_cron_jobs(void);
void inject_cron_job(int template_id, const Job *tmpl);
void rescue_worker_jobs(int worker_id);
void notify_users_on_worker(int worker_id, const char *fmt, ...);
void resolve_dependents_on_complete(int completed_job_id);
void cascade_cancel_dependents(int failed_job_id);

static double monotonic_now(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

static int parse_positive_int(const char *s, int *out) {
    if (!s || *s == '\0') return -1;
    char *end = NULL;
    errno = 0;
    long val = strtol(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || val <= 0 || val > 2147483647L) {
        return -1;
    }
    *out = (int)val;
    return 0;
}

static void populate_job_binary_hash(Job *job) {
    job->bin_hash[0] = '\0';
    if (strchr(job->bin, '/') != NULL && sha256_file_hex(job->bin, job->bin_hash) == 0) {
        job->is_path_cmd = 0;
    } else {
        job->is_path_cmd = 1;
    }
}

static int worker_has_hash_by_id(int worker_id, const char *hash) {
    int found = 0;
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            found = worker_has_hash(&worker_vec->workers[i], hash);
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    return found;
}

static void worker_cache_add_by_id(int worker_id, const char *hash) {
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            if (worker_vec->workers[i].state != DEAD) {
                worker_cache_add(&worker_vec->workers[i], hash);
            }
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
}

static int parse_submit_request(const char *buf, const char *user,
                                SubmitRequest *req, char *err_buf, size_t err_cap) {
    memset(req, 0, sizeof(*req));
    int offset = 0;
    if (sscanf(buf, "SUBMIT %1023s %d %d %d %d %d%n",
               req->job.bin, &req->job.cores, &req->job.ram,
               &req->job.time, &req->job.prio, &req->job.gpu, &offset) != 6) {
        snprintf(err_buf, err_cap, "Invalid SUBMIT syntax");
        return -1;
    }

    char flags_copy[MSG_MAX_LEN];
    snprintf(flags_copy, sizeof(flags_copy), "%s", buf + offset);
    char *sptr = NULL;
    char *tok = strtok_r(flags_copy, " \t", &sptr);
    while (tok != NULL) {
        if (!strcmp(tok, "-depends-on")) {
            char *arg = strtok_r(NULL, " \t", &sptr);
            if (!arg) {
                snprintf(err_buf, err_cap, "Missing value for -depends-on");
                return -1;
            }
            req->has_depends_on = 1;
            snprintf(req->depends_on, sizeof(req->depends_on), "%s", arg);
        } else if (!strcmp(tok, "-group")) {
            char *arg = strtok_r(NULL, " \t", &sptr);
            int gid = 0;
            if (!arg || parse_positive_int(arg, &gid) < 0) {
                snprintf(err_buf, err_cap, "Invalid -group value (must be positive integer)");
                return -1;
            }
            req->has_group = 1;
            req->group_id = gid;
        } else if (!strcmp(tok, "-preemptible")) {
            req->preemptible = 1;
        } else if (!strcmp(tok, "-every")) {
            char *arg = strtok_r(NULL, " \t", &sptr);
            int sec = 0;
            if (!arg || parse_positive_int(arg, &sec) < 0) {
                snprintf(err_buf, err_cap, "Invalid -every value (must be positive integer)");
                return -1;
            }
            req->has_every = 1;
            req->every_sec = sec;
        } else {
            snprintf(err_buf, err_cap, "Unknown submit flag: %s", tok);
            return -1;
        }
        tok = strtok_r(NULL, " \t", &sptr);
    }

    if (req->has_every && req->has_depends_on) {
        snprintf(err_buf, err_cap, "Cannot combine -every with -depends-on");
        return -1;
    }

    req->job.state = QUEUED;
    req->job.queued_at = time(NULL);
    snprintf(req->job.user, sizeof(req->job.user), "%s", user);
    req->job.group_id = req->has_group ? req->group_id : 0;
    req->job.preemptible = req->preemptible;
    populate_job_binary_hash(&req->job);
    return 0;
}

static int release_preemption_holds_locked(int holder_job_id) {
    int released = 0;
    for (size_t i = 0; i < job_table->size; i++) {
        Job *j = job_table->entries[i];
        if (j->held_by_job_id == holder_job_id) {
            j->held_by_job_id = 0;
            released++;
        }
    }
    return released;
}

void release_preemption_holds(int holder_job_id) {
    pthread_mutex_lock(&job_table->mut);
    int released = release_preemption_holds_locked(holder_job_id);
    pthread_mutex_unlock(&job_table->mut);
    if (released > 0) {
        wakeup_scheduler();
    }
}

static void dep_list_add_unique(int **deps, size_t *count, size_t *cap, int id) {
    for (size_t i = 0; i < *count; i++) {
        if ((*deps)[i] == id) return;
    }
    if (*count == *cap) {
        size_t new_cap = (*cap == 0) ? 8 : (*cap * 2);
        int *tmp = (int *)realloc(*deps, new_cap * sizeof(int));
        if (!tmp) error("scheduler: realloc error");
        *deps = tmp;
        *cap = new_cap;
    }
    (*deps)[(*count)++] = id;
}

static int resolve_deps_spec_locked(const char *spec, int **out_deps, size_t *out_count,
                                    char *err_buf, size_t err_cap) {
    *out_deps = NULL;
    *out_count = 0;
    if (!spec || *spec == '\0') {
        snprintf(err_buf, err_cap, "Empty -depends-on specification");
        return -1;
    }

    int *deps = NULL;
    size_t count = 0;
    size_t cap = 0;
    const char *p = spec;

    while (1) {
        const char *comma = strchr(p, ',');
        size_t len = comma ? (size_t)(comma - p) : strlen(p);
        if (len == 0 || len >= 64) {
            free(deps);
            snprintf(err_buf, err_cap, "Invalid -depends-on specification");
            return -1;
        }
        char tok[64];
        memcpy(tok, p, len);
        tok[len] = '\0';

        if (tok[0] == 'g') {
            int gid = 0;
            if (parse_positive_int(tok + 1, &gid) < 0) {
                free(deps);
                snprintf(err_buf, err_cap, "Invalid group dependency: %s", tok);
                return -1;
            }
            int found_group = 0;
            for (size_t i = 0; i < job_table->size; i++) {
                Job *j = job_table->entries[i];
                if (j->group_id == gid) {
                    dep_list_add_unique(&deps, &count, &cap, j->job_id);
                    found_group = 1;
                }
            }
            if (!found_group) {
                free(deps);
                snprintf(err_buf, err_cap, "Group %d not found", gid);
                return -1;
            }
        } else {
            int dep_id = 0;
            if (parse_positive_int(tok, &dep_id) < 0) {
                free(deps);
                snprintf(err_buf, err_cap, "Invalid dependency job ID: %s", tok);
                return -1;
            }
            if (!job_table_get_locked(dep_id)) {
                free(deps);
                snprintf(err_buf, err_cap, "Dependency job %d not found", dep_id);
                return -1;
            }
            dep_list_add_unique(&deps, &count, &cap, dep_id);
        }

        if (!comma) break;
        p = comma + 1;
    }

    *out_deps = deps;
    *out_count = count;
    return 0;
}

static int job_has_dep(const Job *j, int dep_id) {
    for (size_t i = 0; i < j->dep_count; i++) {
        if (j->deps[i] == dep_id) return 1;
    }
    return 0;
}

static int submit_job_with_deps(const SubmitRequest *req, int *out_job_id,
                                JobState *out_initial_state, int *out_failed_dep_id,
                                char *err_buf, size_t err_cap) {
    pthread_mutex_lock(&queue->mut);
    pthread_mutex_lock(&job_table->mut);

    int *deps = NULL;
    size_t dep_count = 0;
    if (resolve_deps_spec_locked(req->depends_on, &deps, &dep_count, err_buf, err_cap) < 0) {
        pthread_mutex_unlock(&job_table->mut);
        pthread_mutex_unlock(&queue->mut);
        return -2;
    }

    int failed_dep = -1;
    int all_completed = 1;
    for (size_t i = 0; i < dep_count; i++) {
        Job *d = job_table_get_locked(deps[i]);
        if (!d) {
            all_completed = 0;
            continue;
        }
        if (d->state == FAILED || d->state == FAILED_PERMANENT || d->state == CANCELLED) {
            failed_dep = d->job_id;
            all_completed = 0;
            break;
        }
        if (d->state != COMPLETED) {
            all_completed = 0;
        }
    }

    if (failed_dep == -1 && all_completed && queue->size >= JOB_QUEUE_LIMIT) {
        free(deps);
        pthread_mutex_unlock(&job_table->mut);
        pthread_mutex_unlock(&queue->mut);
        return -1;
    }

    Job tmpl = req->job;
    if (failed_dep != -1) {
        tmpl.state = CANCELLED;
    } else if (all_completed) {
        tmpl.state = QUEUED;
        tmpl.queued_at = time(NULL);
    } else {
        tmpl.state = WAITING;
    }

    Job *inserted = job_table_insert_locked(&tmpl);
    job_set_deps_locked(inserted, deps, dep_count);
    free(deps);

    if (inserted->state == QUEUED) {
        if (queue->size == queue->capacity) {
            int new_cap = queue->capacity * 2;
            int *tmp = (int *)realloc(queue->job_ids, (size_t)new_cap * sizeof(int));
            if (!tmp) {
                pthread_mutex_unlock(&job_table->mut);
                pthread_mutex_unlock(&queue->mut);
                error("scheduler: realloc error");
            }
            queue->job_ids = tmp;
            queue->capacity = new_cap;
        }
        queue->job_ids[queue->size++] = inserted->job_id;
    }

    if (out_job_id) *out_job_id = inserted->job_id;
    if (out_initial_state) *out_initial_state = inserted->state;
    if (out_failed_dep_id) *out_failed_dep_id = failed_dep;

    pthread_mutex_unlock(&job_table->mut);
    pthread_mutex_unlock(&queue->mut);
    return 0;
}

void resolve_dependents_on_complete(int completed_job_id) {
    pthread_mutex_lock(&queue->mut);
    pthread_mutex_lock(&job_table->mut);

    size_t max_u = job_table->size;
    UnlockedJob *unlocked = max_u > 0 ? (UnlockedJob *)malloc(max_u * sizeof(UnlockedJob)) : NULL;
    size_t unlocked_count = 0;
    time_t now = time(NULL);

    if (unlocked) {
        for (size_t i = 0; i < job_table->size; i++) {
            Job *j = job_table->entries[i];
            if (j->state != WAITING || j->dep_count == 0) continue;
            if (!job_has_dep(j, completed_job_id)) continue;

            int all_done = 1;
            for (size_t d = 0; d < j->dep_count; d++) {
                Job *dep = job_table_get_locked(j->deps[d]);
                if (!dep || dep->state != COMPLETED) {
                    all_done = 0;
                    break;
                }
            }
            if (all_done) {
                j->state = QUEUED;
                j->queued_at = now;
                requeue_job_id_locked(j->job_id);
                unlocked[unlocked_count].job_id = j->job_id;
                snprintf(unlocked[unlocked_count].user, sizeof(unlocked[unlocked_count].user),
                         "%s", j->user);
                unlocked_count++;
            }
        }
    }

    pthread_mutex_unlock(&job_table->mut);
    pthread_mutex_unlock(&queue->mut);

    for (size_t i = 0; i < unlocked_count; i++) {
        log_line("SCHEDULER", "Job %d WAITING -> QUEUED (dependency satisfied)", unlocked[i].job_id);
        send_to_user(unlocked[i].user,
                     "EVENT Job %d moved from WAITING to QUEUED (dependency satisfied).",
                     unlocked[i].job_id);
    }

    free(unlocked);
    if (unlocked_count > 0) {
        wakeup_scheduler();
    }
}

void cascade_cancel_dependents(int failed_job_id) {
    pthread_mutex_lock(&job_table->mut);

    size_t max_n = job_table->size;
    int *bfs = max_n > 0 ? (int *)malloc((max_n + 1) * sizeof(int)) : NULL;
    CascadedCancel *cancelled = max_n > 0 ? (CascadedCancel *)malloc(max_n * sizeof(CascadedCancel)) : NULL;
    size_t head = 0, tail = 0;
    size_t cancel_count = 0;

    if (bfs && cancelled) {
        bfs[tail++] = failed_job_id;
        while (head < tail) {
            int dep_id = bfs[head++];
            for (size_t i = 0; i < job_table->size; i++) {
                Job *j = job_table->entries[i];
                if (j->state != WAITING || j->dep_count == 0) continue;
                if (!job_has_dep(j, dep_id)) continue;

                j->state = CANCELLED;
                j->worker_id = -1;
                CascadedCancel *cc = &cancelled[cancel_count++];
                cc->job_id = j->job_id;
                cc->failed_dep_id = dep_id;
                snprintf(cc->user, sizeof(cc->user), "%s", j->user);
                cc->log_subs = NULL;
                cc->log_sub_count = 0;
                job_detach_subscribers_locked(j, &cc->log_subs, &cc->log_sub_count);
                bfs[tail++] = j->job_id;
            }
        }
    }

    pthread_mutex_unlock(&job_table->mut);

    for (size_t i = 0; i < cancel_count; i++) {
        log_line("SCHEDULER", "Job %d WAITING -> CANCELLED (dependency %d failed)",
                 cancelled[i].job_id, cancelled[i].failed_dep_id);
        send_log_end_to_subs(cancelled[i].log_subs, cancelled[i].log_sub_count,
                             cancelled[i].job_id, CANCELLED);
        send_to_user(cancelled[i].user,
                     "EVENT Job %d WAITING -> CANCELLED (dependency %d failed).",
                     cancelled[i].job_id, cancelled[i].failed_dep_id);
    }

    free(bfs);
    free(cancelled);
}

void inject_cron_job(int template_id, const Job *tmpl) {
    Job job = *tmpl;
    job.state = QUEUED;
    job.queued_at = time(NULL);
    populate_job_binary_hash(&job);
    int job_id = -1;
    if (submit_queued_job(&job, &job_id) == 0) {
        int run_num = cron_table_inc_runs(template_id);
        log_line("SCHEDULER", "Cron %d injected Job %d (run #%d)", template_id, job_id, run_num);
        send_to_user(job.user, "EVENT Cron %d injected Job %d (run #%d).",
                     template_id, job_id, run_num);
        wakeup_scheduler();
    } else {
        log_line("SCHEDULER", "Cron %d failed to inject job (QUEUE_FULL)", template_id);
    }
}

void check_cron_jobs(void) {
    DueCron *due = NULL;
    size_t count = 0;
    cron_table_collect_due(monotonic_now(), &due, &count);
    for (size_t i = 0; i < count; i++) {
        inject_cron_job(due[i].id, &due[i].tmpl);
    }
    free(due);
}

void* cache_miss_resend_thread(void* arg) {
    CacheMissResendArgs *args = (CacheMissResendArgs *)arg;
    WorkerSock *ws = args->ws;
    int worker_id = args->worker_id;
    JobDispatch dispatch = args->dispatch;
    free(args);
    send_job_to_worker(ws, worker_id, dispatch, NULL, 0, 1, 0);
    return NULL;
}

static int parse_port(const char *s, int *out) {
    if (!s || *s == '\0') return -1;
    for (const unsigned char *p = (const unsigned char *)s; *p != '\0'; p++) {
        if (*p < '0' || *p > '9') return -1;
    }
    char *end = NULL;
    errno = 0;
    long val = strtol(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || val < 1 || val > 65535) {
        return -1;
    }
    *out = (int)val;
    return 0;
}

static void print_usage(const char *prog) {
    fprintf(stderr, "Usage: %s <port> <FIFO|PRIORITY> [-discovery-port <port>]\n", prog);
    exit(EXIT_FAILURE);
}

int main(int argc, char** argv) {
    signal(SIGPIPE, SIG_IGN);
    if (argc != 3 && argc != 5) {
        fprintf(stderr, "scheduler: invalid arguments\n");
        print_usage(argv[0]);
    }
    if (parse_port(argv[1], &port) < 0) {
        fprintf(stderr, "scheduler: invalid TCP port '%s' (must be 1..65535)\n", argv[1]);
        print_usage(argv[0]);
    }
    if (!strcmp(argv[2], "FIFO")) {
        algo = 0;
    } else if (!strcmp(argv[2], "PRIORITY")) {
        algo = 1;
    } else {
        fprintf(stderr, "scheduler: invalid scheduling algorithm '%s' (expected FIFO or PRIORITY)\n", argv[2]);
        print_usage(argv[0]);
    }
    if (argc == 5) {
        if (strcmp(argv[3], "-discovery-port") != 0) {
            fprintf(stderr, "scheduler: unknown flag '%s'\n", argv[3]);
            print_usage(argv[0]);
        }
        if (parse_port(argv[4], &disc_port) < 0) {
            fprintf(stderr, "scheduler: invalid discovery port '%s' (must be 1..65535)\n", argv[4]);
            print_usage(argv[0]);
        }
    }
    disc_sock = get_discovery_socket(disc_port);
    sock = get_tcp_socket(port);
    worker_vec = new_worker_vector();
    client_vec = new_client_vector();
    init_job_table();
    init_queue();
    init_cron_table();
    pthread_mutex_init(&worker_vec_mut, NULL);
    pthread_mutex_init(&client_vec_mut, NULL);
    pthread_mutex_init(&sched_mut, NULL);
    pthread_cond_init(&sched_cond, NULL);
    pthread_create(&disc_thr, NULL, discovery_thread, NULL);
    pthread_create(&sched_thr, NULL, scheduler_thread, NULL);
    pthread_create(&hb_thr, NULL, heartbeat_thread, NULL);
    pthread_create(&cron_thr, NULL, cron_thread, NULL);
    pthread_detach(disc_thr);
    pthread_detach(sched_thr);
    pthread_detach(hb_thr);
    pthread_detach(cron_thr);
    log_line("SCHEDULER", "Started on port %d. Algorithm: %s", port, algo == 0 ? "FIFO" : "PRIORITY");
    log_line("SCHEDULER", "Discovery responder listening on UDP port %d.", disc_port);
    log_line("SCHEDULER", "Listening for incoming connections...");
    while (1) {
        struct sockaddr_in saddr;
        socklen_t slen = sizeof(saddr);
        int conn_sock = accept(sock, (struct sockaddr*)&saddr, &slen);
        if (conn_sock < 0) {
            if (errno == EINTR) continue;
            error("scheduler: accept error");
        }
        int *conn_sock_ptr = malloc(sizeof(int));
        *conn_sock_ptr = conn_sock;
        pthread_t thr;
        pthread_create(&thr, NULL, handle_connection, conn_sock_ptr);
        pthread_detach(thr);
    }
    return 0;
}

void get_local_ip(char* buf, struct sockaddr_in* addr, size_t buf_len) {
    sprintf(buf, "127.0.0.1");
    int tmp = socket(AF_INET, SOCK_DGRAM, 0);
    if (tmp < 0) return;
    if (connect(tmp, (const struct sockaddr *)addr, sizeof(*addr)) == 0) {
        struct sockaddr_in local_addr;
        socklen_t len = sizeof(local_addr);
        if (getsockname(tmp, (struct sockaddr *)&local_addr, &len) == 0) {
            inet_ntop(AF_INET, &local_addr.sin_addr, buf, buf_len);
        }
    }
    close(tmp);
}

void* discovery_thread(void* arg) {
    (void)arg;
    char buf[256];
    while (1) {
        struct sockaddr_in saddr;
        socklen_t slen = sizeof(saddr);
        memset(&saddr, 0, slen);
        if (recv_udp_msg(disc_sock, buf, sizeof(buf), &saddr, &slen) < 0) {
            error("scheduler: recv error");
        }
        if (!strcmp(buf, "WORKER CON") || !strcmp(buf, "CLIENT CON")) {
            char ip[INET_ADDRSTRLEN + 1];
            get_local_ip(ip, &saddr, sizeof(ip));
            send_udp_msg(disc_sock, &saddr, slen, "SCHEDULER %s %d", ip, port);
        }
    }
    return NULL;
}

void* handle_connection(void* arg) {
    int conn_sock = *(int*)arg;
    free(arg);
    msg_reader_t reader;
    msg_reader_init(&reader, conn_sock);
    char buf[256];
    if (!recv_msg(&reader, buf, sizeof(buf))) {
        close(conn_sock);
        return NULL;
    }
    char *sptr;
    char *tok = strtok_r(buf, " ", &sptr);
    if (tok != NULL && !strcmp(tok, "WORKER")) {
        tok = strtok_r(NULL, " ", &sptr);
        if (tok != NULL && !strcmp(tok, "SETUP")) {
            tok = strtok_r(NULL, " ", &sptr);
            int cores, ram, gpu;
            if (tok != NULL) {
                sscanf(tok, "%d", &cores);
                tok = strtok_r(NULL, " ", &sptr);
                if (tok != NULL) {
                    sscanf(tok, "%d", &ram);
                    tok = strtok_r(NULL, " ", &sptr);
                    if (tok != NULL) {
                        sscanf(tok, "%d", &gpu);
                        WorkerSock *ws = worker_sock_create(conn_sock);
                        if (!ws) {
                            close(conn_sock);
                            return NULL;
                        }
                        pthread_mutex_lock(&worker_vec_mut);
                        Worker worker = {
                            .id = (int)worker_vec->size + 1,
                            .cores = cores,
                            .ram = ram,
                            .gpu = gpu,
                            .free_cores = cores,
                            .free_ram = ram,
                            .free_gpu = gpu,
                            .jobs = 0,
                            .cpu_load = 0.0,
                            .missed_heartbeats = 0,
                            .last_heartbeat = monotonic_now(),
                            .state = ALIVE,
                            .sock = ws,
                            .cached_hashes = NULL,
                            .cache_count = 0,
                            .cache_cap = 0
                        };
                        if (send_msg(conn_sock, "SCHEDULER %d", worker.id) < 0) {
                            pthread_mutex_unlock(&worker_vec_mut);
                            worker_sock_close(ws);
                            worker_sock_release(ws);
                            return NULL;
                        }
                        worker_sock_retain(ws);
                        push_back(worker_vec, worker);
                        pthread_mutex_unlock(&worker_vec_mut);
                        log_line("SCHEDULER", "Worker %d connected (ALIVE). Cores: %d, RAM: %dMB, GPU: %d",
                                 worker.id, worker.cores, worker.ram, worker.gpu);
                        worker_args_t* args = malloc(sizeof(worker_args_t));
                        args->worker_id = worker.id;
                        args->sock = ws;
                        args->reader = reader;
                        pthread_t thr;
                        pthread_create(&thr, NULL, handle_worker, args);
                        pthread_detach(thr);
                        wakeup_scheduler();
                        return NULL;
                    }
                }
            }
        }
    } else if (tok != NULL && !strcmp(tok, "CLIENT")) {
        tok = strtok_r(NULL, " ", &sptr);
        if (tok != NULL && !strcmp(tok, "USER")) {
            tok = strtok_r(NULL, " ", &sptr);
            if (tok != NULL) {
                ClientSock *cs = client_sock_create(conn_sock);
                if (!cs) {
                    close(conn_sock);
                    return NULL;
                }
                if (send_msg(conn_sock, "SCHEDULER LOGIN") < 0) {
                    client_sock_close(cs);
                    client_sock_release(cs);
                    return NULL;
                }
                pthread_mutex_lock(&client_vec_mut);
                client_sock_retain(cs);
                int client_id = client_push_back(client_vec, tok, cs);
                pthread_mutex_unlock(&client_vec_mut);
                log_line("SCHEDULER", "Client '%s' connected.", tok);
                client_args_t* args = malloc(sizeof(client_args_t));
                args->client_id = client_id;
                args->sock = cs;
                snprintf(args->user, sizeof(args->user), "%s", tok);
                args->reader = reader;
                pthread_t thr;
                pthread_create(&thr, NULL, handle_client, args);
                pthread_detach(thr);
                return NULL;
            }
        }
    }
    close(conn_sock);
    return NULL;
}

void* handle_worker(void* arg) {
    worker_args_t* args = (worker_args_t*)arg;
    int worker_id = args->worker_id;
    WorkerSock *ws = args->sock;
    msg_reader_t reader = args->reader;
    int conn_sock = reader.sock;
    free(args);
    char buf[MSG_MAX_LEN];
    char tmp[MSG_MAX_LEN];
    while (recv_msg(&reader, buf, sizeof(buf))) {
        strcpy(tmp, buf);
        char *sptr;
        char *tok = strtok_r(tmp, " ", &sptr);
        if (tok != NULL && !strcmp(tok, "HEARTBEAT")) {
            double cpu_load = 0.0;
            int reported_jobs = 0;
            int offset = 0;
            int parsed = sscanf(buf, "HEARTBEAT %lf %d%n", &cpu_load, &reported_jobs, &offset);
            if (parsed >= 1) {
                if (cpu_load < 0.0) cpu_load = 0.0;
                if (cpu_load > 100.0) cpu_load = 100.0;
                int recovered = 0;
                int worker_active = 0;
                pthread_mutex_lock(&worker_vec_mut);
                for (size_t i = 0; i < worker_vec->size; i++) {
                    if (worker_vec->workers[i].id == worker_id) {
                        Worker *w = &worker_vec->workers[i];
                        if (w->state != DEAD) {
                            worker_active = 1;
                            w->last_heartbeat = monotonic_now();
                            w->missed_heartbeats = 0;
                            w->cpu_load = cpu_load;
                            if (w->state == SUSPECTED) {
                                w->state = ALIVE;
                                recovered = 1;
                            }
                        }
                        break;
                    }
                }
                pthread_mutex_unlock(&worker_vec_mut);
                if (worker_active && parsed == 2 && reported_jobs > 0) {
                    const char *p = buf + offset;
                    pthread_mutex_lock(&job_table->mut);
                    for (int k = 0; k < reported_jobs; k++) {
                        int jid = 0, cur_ram = 0, consumed = 0;
                        long page_faults = 0;
                        double cpu_time = 0.0;
                        if (sscanf(p, " %d %d %ld %lf%n", &jid, &cur_ram, &page_faults, &cpu_time, &consumed) != 4) {
                            break;
                        }
                        job_table_update_telemetry_locked(jid, worker_id, cur_ram, page_faults, cpu_time);
                        p += consumed;
                    }
                    pthread_mutex_unlock(&job_table->mut);
                }
                if (recovered) {
                    log_line("SCHEDULER", "Worker %d SUSPECTED -> ALIVE (heartbeat received)", worker_id);
                }
                wakeup_scheduler();
            }
        } else if (tok != NULL && !strcmp(tok, "CACHE_LIST")) {
            int count = 0;
            if (sscanf(buf, "CACHE_LIST %d", &count) == 1 && count >= 0) {
                char **hashes = NULL;
                size_t actual = 0;
                int disc = 0;
                if (count > 0) {
                    hashes = (char **)malloc((size_t)count * sizeof(char *));
                    if (!hashes) error("scheduler: malloc error");
                    char hbuf[256];
                    for (int k = 0; k < count; k++) {
                        if (!recv_msg(&reader, hbuf, sizeof(hbuf))) {
                            disc = 1;
                            break;
                        }
                        size_t hlen = strlen(hbuf);
                        while (hlen > 0 && (hbuf[hlen - 1] == '\r' || hbuf[hlen - 1] == ' ')) {
                            hbuf[--hlen] = '\0';
                        }
                        if (hlen == 0) continue;
                        int dup = 0;
                        for (size_t j = 0; j < actual; j++) {
                            if (!strcmp(hashes[j], hbuf)) {
                                dup = 1;
                                break;
                            }
                        }
                        if (dup) continue;
                        hashes[actual] = (char *)malloc(hlen + 1);
                        if (!hashes[actual]) error("scheduler: malloc error");
                        memcpy(hashes[actual], hbuf, hlen + 1);
                        actual++;
                    }
                }
                if (disc) {
                    for (size_t k = 0; k < actual; k++) free(hashes[k]);
                    free(hashes);
                    break;
                }
                pthread_mutex_lock(&worker_vec_mut);
                int updated = 0;
                for (size_t i = 0; i < worker_vec->size; i++) {
                    if (worker_vec->workers[i].id == worker_id) {
                        Worker *w = &worker_vec->workers[i];
                        if (w->state != DEAD) {
                            worker_cache_replace(w, hashes, actual);
                            updated = 1;
                        }
                        break;
                    }
                }
                pthread_mutex_unlock(&worker_vec_mut);
                if (!updated) {
                    for (size_t k = 0; k < actual; k++) free(hashes[k]);
                    free(hashes);
                } else {
                    log_line("SCHEDULER", "Worker %d cache list updated (%zu entries)", worker_id, actual);
                    wakeup_scheduler();
                }
            }
        } else if (tok != NULL && !strcmp(tok, "CACHE_MISS")) {
            int job_id = 0;
            char hash[128] = {0};
            if (sscanf(buf, "CACHE_MISS %d %127s", &job_id, hash) == 2) {
                pthread_mutex_lock(&worker_vec_mut);
                for (size_t i = 0; i < worker_vec->size; i++) {
                    if (worker_vec->workers[i].id == worker_id) {
                        worker_cache_remove(&worker_vec->workers[i], hash);
                        break;
                    }
                }
                pthread_mutex_unlock(&worker_vec_mut);

                JobDispatch dispatch;
                int active = 0;
                pthread_mutex_lock(&job_table->mut);
                Job *j = job_table_get_locked(job_id);
                if (j && j->state == RUNNING && j->worker_id == worker_id) {
                    dispatch = job_make_dispatch(j);
                    job_dispatch_copy_ckpt_locked(&dispatch, j);
                    active = 1;
                }
                pthread_mutex_unlock(&job_table->mut);

                if (active) {
                    log_line("SCHEDULER", "Job %d: cache miss (sha256 %.8s...) on Worker %d, resending binary",
                             job_id, hash, worker_id);
                    CacheMissResendArgs *rargs = (CacheMissResendArgs *)malloc(sizeof(CacheMissResendArgs));
                    if (!rargs) {
                        job_dispatch_free(&dispatch);
                        error("scheduler: malloc error");
                    }
                    worker_sock_retain(ws);
                    rargs->ws = ws;
                    rargs->worker_id = worker_id;
                    rargs->dispatch = dispatch;
                    pthread_t rthr;
                    if (pthread_create(&rthr, NULL, cache_miss_resend_thread, rargs) == 0) {
                        pthread_detach(rthr);
                    } else {
                        worker_sock_release(ws);
                        job_dispatch_free(&rargs->dispatch);
                        free(rargs);
                    }
                }
            }
        } else if (tok != NULL && !strcmp(tok, "CHECKPOINT")) {
            int job_id = 0;
            size_t nbytes = 0;
            if (sscanf(buf, "CHECKPOINT %d %zu", &job_id, &nbytes) == 2) {
                char *data = NULL;
                int disc = 0;
                if (nbytes > 0) {
                    data = (char *)malloc(nbytes);
                    if (!data) error("scheduler: malloc error");
                    if (!recv_bytes(&reader, data, nbytes)) {
                        free(data);
                        disc = 1;
                    }
                }
                if (disc) break;
                int ckpt_num = job_table_save_checkpoint(job_id, worker_id, data, nbytes);
                if (ckpt_num < 0) {
                    free(data);
                } else {
                    log_line("SCHEDULER", "Job %d checkpoint #%d saved (%zu bytes, Worker %d)",
                             job_id, ckpt_num, nbytes, worker_id);
                }
            }
        } else if (tok != NULL && !strcmp(tok, "MIGRATED")) {
            int job_id = 0;
            if (sscanf(buf, "MIGRATED %d", &job_id) == 1) {
                int migrated = 0;
                int ckpt_num = 0;
                char owner[256] = {0};
                pthread_mutex_lock(&queue->mut);
                pthread_mutex_lock(&job_table->mut);
                Job *j = job_table_get_locked(job_id);
                if (j && j->state == RUNNING && j->worker_id == worker_id && j->migrating) {
                    pthread_mutex_lock(&worker_vec_mut);
                    for (size_t i = 0; i < worker_vec->size; i++) {
                        if (worker_vec->workers[i].id == worker_id) {
                            Worker *w = &worker_vec->workers[i];
                            if (w->state != DEAD) {
                                w->jobs--;
                                w->free_cores += j->cores;
                                w->free_ram += j->ram;
                                w->free_gpu += j->gpu;
                            }
                            break;
                        }
                    }
                    pthread_mutex_unlock(&worker_vec_mut);

                    j->state = QUEUED;
                    j->worker_id = -1;
                    j->migrating = 0;
                    j->migrate_exclude_worker = worker_id;
                    if (j->attempts > 0) j->attempts--;
                    j->queued_at = time(NULL);
                    j->running_notified = 0;
                    j->pending_finish = 0;
                    j->cur_ram = 0;
                    j->peak_ram = 0;
                    j->page_faults = 0;
                    j->cpu_time = 0.0;
                    release_preemption_holds_locked(j->job_id);
                    ckpt_num = j->ckpt_num;
                    snprintf(owner, sizeof(owner), "%s", j->user);
                    requeue_job_id_locked(j->job_id);
                    migrated = 1;
                }
                pthread_mutex_unlock(&job_table->mut);
                pthread_mutex_unlock(&queue->mut);

                if (migrated) {
                    log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (migrated off Worker %d, checkpoint #%d)",
                             job_id, worker_id, ckpt_num);
                    send_to_user(owner,
                                 "EVENT Job %d stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #%d.",
                                 job_id, worker_id, ckpt_num);
                    wakeup_scheduler();
                }
            }
        } else if (tok != NULL && !strcmp(tok, "OUTPUT")) {
            int job_id = 0;
            size_t nbytes = 0;
            if (sscanf(buf, "OUTPUT %d %zu", &job_id, &nbytes) == 2) {
                char chunk[4096];
                size_t rem = nbytes;
                int disc = 0;
                while (rem > 0) {
                    size_t to_read = rem < sizeof(chunk) ? rem : sizeof(chunk);
                    if (!recv_bytes(&reader, chunk, to_read)) {
                        disc = 1;
                        break;
                    }
                    ClientSock **subs = NULL;
                    size_t sub_count = 0;
                    if (job_table_append_output_for_worker(job_id, worker_id, chunk, to_read,
                                                           &subs, &sub_count) == 0 && sub_count > 0) {
                        send_log_chunk_to_subs(subs, sub_count, job_id, chunk, to_read);
                    }
                    rem -= to_read;
                }
                if (disc) break;
            }
        } else if (tok != NULL && !strcmp(tok, "DONE")) {
            int job_id = 0, peak_ram = 0;
            int parsed = sscanf(buf, "DONE %d %d", &job_id, &peak_ram);
            if (parsed >= 1) {
                if (parsed < 2 || peak_ram < 0) peak_ram = 0;
                JobDispatch info;
                int defer = 0;
                ClientSock **subs = NULL;
                size_t sub_count = 0;
                if (job_table_finish_job(job_id, worker_id, COMPLETED, 0, NULL, peak_ram,
                                         &info, &defer, &subs, &sub_count) == 0) {
                    release_worker_resources(worker_id, info);
                    release_preemption_holds(job_id);
                    log_line("SCHEDULER", "Job %d RUNNING -> COMPLETED (Worker %d)", job_id, worker_id);
                    send_log_end_to_subs(subs, sub_count, job_id, COMPLETED);
                    if (!defer) {
                        send_to_user(info.user, "EVENT Job %d COMPLETED successfully.", job_id);
                    }
                    resolve_dependents_on_complete(job_id);
                    wakeup_scheduler();
                }
            }
        } else if (tok != NULL && !strcmp(tok, "FAIL")) {
            int job_id = 0, exit_code = 0, peak_ram = 0, offset = 0;
            if (sscanf(buf, "FAIL %d %d %d%n", &job_id, &exit_code, &peak_ram, &offset) == 3) {
                if (peak_ram < 0) peak_ram = 0;
                const char *reason = buf + offset;
                while (*reason == ' ') reason++;
                if (*reason == '\0') reason = "Unknown error";
                JobDispatch info;
                int defer = 0;
                ClientSock **subs = NULL;
                size_t sub_count = 0;
                if (job_table_finish_job(job_id, worker_id, FAILED, exit_code, reason, peak_ram,
                                         &info, &defer, &subs, &sub_count) == 0) {
                    release_worker_resources(worker_id, info);
                    release_preemption_holds(job_id);
                    log_line("SCHEDULER", "Job %d RUNNING -> FAILED (Worker %d, %s)", job_id, worker_id, reason);
                    send_log_end_to_subs(subs, sub_count, job_id, FAILED);
                    if (!defer) {
                        send_to_user(info.user, "EVENT Job %d FAILED. Reason: %s", job_id, reason);
                    }
                    cascade_cancel_dependents(job_id);
                    wakeup_scheduler();
                }
            }
        } else if (tok != NULL && !strcmp(tok, "DRAIN")) {
            int changed = 0;
            char prev_state[32];
            pthread_mutex_lock(&worker_vec_mut);
            for (size_t i = 0; i < worker_vec->size; i++) {
                if (worker_vec->workers[i].id == worker_id) {
                    Worker *w = &worker_vec->workers[i];
                    if (w->state != DEAD && w->state != DRAINING) {
                        state_to_str(w->state, prev_state);
                        w->state = DRAINING;
                        w->last_heartbeat = monotonic_now();
                        w->missed_heartbeats = 0;
                        changed = 1;
                    }
                    break;
                }
            }
            pthread_mutex_unlock(&worker_vec_mut);
            if (changed) {
                log_line("SCHEDULER", "Worker %d %s -> DRAINING (drain requested)", worker_id, prev_state);
            }
        }
    }
    WorkerSock *vec_ws = NULL;
    int became_dead = 0;
    int drained_cleanly = 0;
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            Worker *w = &worker_vec->workers[i];
            if (w->state == DRAINING && w->jobs == 0) {
                drained_cleanly = 1;
            } else if (w->state != DEAD) {
                w->state = DEAD;
                w->jobs = 0;
                w->free_cores = w->cores;
                w->free_ram = w->ram;
                w->free_gpu = w->gpu;
                became_dead = 1;
            }
            worker_cache_clear(w);
            vec_ws = w->sock;
            w->sock = NULL;
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    shutdown(conn_sock, SHUT_RDWR);
    worker_sock_close(ws);
    worker_sock_release(vec_ws);
    worker_sock_release(ws);
    if (drained_cleanly) {
        log_line("SCHEDULER", "Worker %d DRAINING -> exited gracefully (drain complete)", worker_id);
    } else if (became_dead) {
        log_line("SCHEDULER", "Worker %d -> DEAD (disconnected)", worker_id);
        rescue_worker_jobs(worker_id);
    }
    return NULL;
}

int handle_follow_request(ClientSock *cs, int client_id, const char *user, int job_id) {
    char *out_buf = NULL;
    size_t out_len = 0;
    int is_terminal = 0;
    JobState state = INVALID;
    int err = 0;
    int found = 0;
    pthread_mutex_lock(&cs->mut);
    if (cs->closed || cs->fd < 0) {
        pthread_mutex_unlock(&cs->mut);
        return -1;
    }
    if (job_table_follow_job(job_id, client_id, cs, &out_buf, &out_len, &is_terminal, &state) == 0) {
        found = 1;
        if (send_msg(cs->fd, "FOLLOW %d %zu", job_id, out_len) < 0) {
            err = 1;
        } else if (out_len > 0 && send_bytes(cs->fd, out_buf, out_len) < 0) {
            err = 1;
        } else if (is_terminal) {
            char state_str[32];
            job_state_to_str(state, state_str);
            if (send_msg(cs->fd, "LOG_END %d %s", job_id, state_str) < 0) {
                err = 1;
            }
        }
    } else {
        if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) {
            err = 1;
        }
    }
    pthread_mutex_unlock(&cs->mut);
    free(out_buf);
    if (found && !err) {
        log_line("SCHEDULER", "Client '%s' following Job %d logs", user, job_id);
    }
    return err ? -1 : 0;
}

void* handle_client(void* arg) {
    client_args_t* args = (client_args_t*)arg;
    int client_id = args->client_id;
    char user[256];
    strcpy(user, args->user);
    ClientSock *cs = args->sock;
    msg_reader_t reader = args->reader;
    int conn_sock = reader.sock;
    free(args);
    char buf[MSG_MAX_LEN];
    char tmp[MSG_MAX_LEN];
    while (recv_msg(&reader, buf, sizeof(buf))) {
        strcpy(tmp, buf);
        char *sptr;
        char *tok = strtok_r(tmp, " ", &sptr);
        if (tok != NULL && !strcmp(tok, "SUBMIT")) {
            SubmitRequest req;
            char parse_err[256] = {0};
            int err = 0;
            if (parse_submit_request(buf, user, &req, parse_err, sizeof(parse_err)) < 0) {
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0 || send_msg(cs->fd, "ERROR %s", parse_err) < 0) {
                    err = 1;
                }
                pthread_mutex_unlock(&cs->mut);
                if (err) break;
                continue;
            }
            if (req.has_every) {
                int tid = cron_table_add(&req.job, req.every_sec,
                                         monotonic_now() + (double)req.every_sec);
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0 || send_msg(cs->fd, "CRON %d", tid) < 0) {
                    err = 1;
                }
                pthread_mutex_unlock(&cs->mut);
                log_line("SCHEDULER", "Cron %d REGISTERED by %s (every %ds, %s)",
                         tid, user, req.every_sec, req.job.bin);
                inject_cron_job(tid, &req.job);
                if (err) break;
                continue;
            }
            if (req.has_depends_on) {
                int job_id = -1;
                JobState init_state = INVALID;
                int failed_dep = -1;
                char dep_err[256] = {0};
                int res = submit_job_with_deps(&req, &job_id, &init_state, &failed_dep,
                                               dep_err, sizeof(dep_err));
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0) {
                    err = 1;
                } else if (res == -2) {
                    if (send_msg(cs->fd, "ERROR %s", dep_err) < 0) err = 1;
                } else if (res == -1) {
                    if (send_msg(cs->fd, "QUEUE_FULL") < 0) err = 1;
                } else {
                    if (send_msg(cs->fd, "JOB %d", job_id) < 0) err = 1;
                }
                pthread_mutex_unlock(&cs->mut);
                if (res == 0) {
                    if (init_state == WAITING) {
                        log_line("SCHEDULER", "Job %d SUBMITTED by %s (WAITING on %s)",
                                 job_id, user, req.depends_on);
                    } else if (init_state == QUEUED) {
                        log_line("SCHEDULER", "Job %d SUBMITTED by %s (dependencies satisfied)",
                                 job_id, user);
                        wakeup_scheduler();
                    } else if (init_state == CANCELLED) {
                        log_line("SCHEDULER", "Job %d SUBMITTED by %s -> CANCELLED (dependency %d failed)",
                                 job_id, user, failed_dep);
                        send_to_user(user,
                                     "EVENT Job %d WAITING -> CANCELLED (dependency %d failed).",
                                     job_id, failed_dep);
                    }
                } else if (res == -1) {
                    log_line("SCHEDULER", "Job submission by %s rejected (QUEUE_FULL)", user);
                }
                if (err) break;
                continue;
            }
            int job_id = -1;
            int added = submit_queued_job(&req.job, &job_id);
            pthread_mutex_lock(&cs->mut);
            if (cs->closed || cs->fd < 0) {
                err = 1;
            } else if (added < 0) {
                if (send_msg(cs->fd, "QUEUE_FULL") < 0) err = 1;
            } else {
                if (send_msg(cs->fd, "JOB %d", job_id) < 0) err = 1;
            }
            pthread_mutex_unlock(&cs->mut);
            if (added == 0) {
                log_line("SCHEDULER", "Job %d SUBMITTED by %s", job_id, user);
                wakeup_scheduler();
            } else {
                log_line("SCHEDULER", "Job submission by %s rejected (QUEUE_FULL)", user);
            }
            if (err) break;
        } else if (tok != NULL && !strcmp(tok, "CRONS")) {
            CronSnapshot *snap = NULL;
            size_t count = 0;
            cron_table_snapshot_active(&snap, &count);
            int err = 0;
            pthread_mutex_lock(&cs->mut);
            if (cs->closed || cs->fd < 0) {
                err = 1;
            } else if (send_msg(cs->fd, "CRONS %zu", count) < 0) {
                err = 1;
            } else {
                for (size_t i = 0; i < count; i++) {
                    if (send_msg(cs->fd, "%d %d %d %s %s",
                                 snap[i].id, snap[i].interval, snap[i].runs,
                                 snap[i].user, snap[i].bin) < 0) {
                        err = 1;
                        break;
                    }
                }
            }
            pthread_mutex_unlock(&cs->mut);
            free(snap);
            if (err) break;
        } else if (tok != NULL && !strcmp(tok, "CANCEL_CRON")) {
            int tid = 0;
            int err = 0;
            if (sscanf(buf, "CANCEL_CRON %d", &tid) == 1) {
                int res = cron_table_cancel(tid);
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0) {
                    err = 1;
                } else if (res == 0) {
                    if (send_msg(cs->fd, "CRON_CANCELLED %d", tid) < 0) err = 1;
                } else if (res == -2) {
                    if (send_msg(cs->fd, "ERROR Cron %d already cancelled", tid) < 0) err = 1;
                } else {
                    if (send_msg(cs->fd, "ERROR Cron %d not found", tid) < 0) err = 1;
                }
                pthread_mutex_unlock(&cs->mut);
                if (res == 0) {
                    log_line("SCHEDULER", "Cron %d CANCELLED (requested by %s)", tid, user);
                }
            } else {
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0 ||
                    send_msg(cs->fd, "ERROR Invalid cron template ID") < 0) {
                    err = 1;
                }
                pthread_mutex_unlock(&cs->mut);
            }
            if (err) break;
        } else if (tok != NULL && !strcmp(tok, "MIGRATE")) {
            int job_id = 0;
            int err = 0;
            if (sscanf(buf, "MIGRATE %d", &job_id) == 1) {
                int found = 0;
                int started = 0;
                int already_migrating = 0;
                int target_worker_id = -1;
                int ckpt_num = 0;
                JobState cur_state = INVALID;
                WorkerSock *target_ws = NULL;

                pthread_mutex_lock(&job_table->mut);
                Job *j = job_table_get_locked(job_id);
                if (j) {
                    found = 1;
                    cur_state = j->state;
                    if (j->state == RUNNING) {
                        if (j->migrating) {
                            already_migrating = 1;
                        } else {
                            pthread_mutex_lock(&worker_vec_mut);
                            for (size_t i = 0; i < worker_vec->size; i++) {
                                if (worker_vec->workers[i].id == j->worker_id) {
                                    Worker *w = &worker_vec->workers[i];
                                    if (w->state != DEAD && w->sock != NULL) {
                                        target_ws = w->sock;
                                        worker_sock_retain(target_ws);
                                        target_worker_id = w->id;
                                    }
                                    break;
                                }
                            }
                            pthread_mutex_unlock(&worker_vec_mut);
                            if (target_ws) {
                                j->migrating = 1;
                                ckpt_num = j->ckpt_num;
                                started = 1;
                            }
                        }
                    }
                }
                pthread_mutex_unlock(&job_table->mut);

                if (started) {
                    pthread_mutex_lock(&target_ws->mut);
                    if (!target_ws->closed && target_ws->fd >= 0) {
                        if (send_msg(target_ws->fd, "MIGRATE %d", job_id) < 0) {
                            shutdown(target_ws->fd, SHUT_RDWR);
                        }
                    }
                    pthread_mutex_unlock(&target_ws->mut);
                    worker_sock_release(target_ws);

                    pthread_mutex_lock(&cs->mut);
                    if (cs->closed || cs->fd < 0 ||
                        send_msg(cs->fd, "MIGRATING %d %d %d", job_id, target_worker_id, ckpt_num) < 0) {
                        err = 1;
                    }
                    pthread_mutex_unlock(&cs->mut);
                    log_line("SCHEDULER", "Job %d migration requested by %s (Worker %d, checkpoint #%d)",
                             job_id, user, target_worker_id, ckpt_num);
                } else {
                    pthread_mutex_lock(&cs->mut);
                    if (cs->closed || cs->fd < 0) {
                        err = 1;
                    } else if (!found) {
                        if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) err = 1;
                    } else if (already_migrating) {
                        if (send_msg(cs->fd, "ERROR Job %d cannot be migrated (state: MIGRATING)", job_id) < 0) err = 1;
                    } else {
                        char state_str[32];
                        job_state_to_str(cur_state, state_str);
                        if (send_msg(cs->fd, "ERROR Job %d cannot be migrated (state: %s)",
                                     job_id, state_str) < 0) err = 1;
                    }
                    pthread_mutex_unlock(&cs->mut);
                }
            } else {
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0 ||
                    send_msg(cs->fd, "ERROR Invalid MIGRATE syntax") < 0) {
                    err = 1;
                }
                pthread_mutex_unlock(&cs->mut);
            }
            if (err) break;
        } else if (tok != NULL && !strcmp(tok, "CKPT_STATUS")) {
            int job_id = 0;
            int err = 0;
            if (sscanf(buf, "CKPT_STATUS %d", &job_id) == 1) {
                JobCkptStatus st;
                int found = (job_table_get_ckpt_status(job_id, &st) == 0);
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0) {
                    err = 1;
                } else if (!found) {
                    if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) err = 1;
                } else {
                    if (send_msg(cs->fd, "CKPT_STATUS %d %d %zu %ld",
                                 job_id, st.ckpt_num, st.size_bytes, st.age_sec) < 0) err = 1;
                }
                pthread_mutex_unlock(&cs->mut);
            } else {
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0 ||
                    send_msg(cs->fd, "ERROR Invalid CKPT_STATUS syntax") < 0) {
                    err = 1;
                }
                pthread_mutex_unlock(&cs->mut);
            }
            if (err) break;
        } else if (tok != NULL && !strcmp(tok, "NODES")) {
            pthread_mutex_lock(&worker_vec_mut);
            size_t total = worker_vec->size;
            Worker *snap = total > 0 ? malloc(total * sizeof(Worker)) : NULL;
            size_t count = 0;
            if (snap) {
                for (size_t i = 0; i < total; i++) {
                    Worker *w = &worker_vec->workers[i];
                    if (w->state == DRAINING && w->sock == NULL) continue;
                    snap[count++] = *w;
                }
            }
            pthread_mutex_unlock(&worker_vec_mut);
            int err = 0;
            pthread_mutex_lock(&cs->mut);
            if (cs->closed || cs->fd < 0 || (total > 0 && !snap)) {
                err = 1;
            } else if (send_msg(cs->fd, "WORKERS %d", (int)count) < 0) {
                err = 1;
            } else {
                for (size_t i = 0; i < count; i++) {
                    Worker *w = &snap[i];
                    state_to_str(w->state, buf);
                    if (send_msg(cs->fd, "%d %s %d %d %d %d %d %d %d",
                                 w->id, buf, w->free_cores, w->cores,
                                 w->free_ram, w->ram, w->free_gpu, w->gpu, w->jobs) < 0) {
                        err = 1;
                        break;
                    }
                }
            }
            pthread_mutex_unlock(&cs->mut);
            free(snap);
            if (err) break;
        } else if (tok != NULL && !strcmp(tok, "STATUS")) {
            int job_id = 0;
            if (sscanf(buf, "STATUS %d", &job_id) == 1) {
                JobStatus st;
                int found = (job_table_get_status(job_id, &st) == 0);
                int err = 0;
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0) {
                    err = 1;
                } else if (!found) {
                    if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) err = 1;
                } else {
                    char state_str[32];
                    job_state_to_str(st.state, state_str);
                    if ((st.state == FAILED || st.state == FAILED_PERMANENT) && st.fail_reason[0] != '\0') {
                        if (send_msg(cs->fd, "STATUS %d %s %d %s %d %d %d %ld %.2f %s",
                                     st.job_id, state_str, st.worker_id, st.user,
                                     st.cur_ram, st.peak_ram, st.ram,
                                     st.page_faults, st.cpu_time, st.fail_reason) < 0) err = 1;
                    } else {
                        if (send_msg(cs->fd, "STATUS %d %s %d %s %d %d %d %ld %.2f",
                                     st.job_id, state_str, st.worker_id, st.user,
                                     st.cur_ram, st.peak_ram, st.ram,
                                     st.page_faults, st.cpu_time) < 0) err = 1;
                    }
                }
                pthread_mutex_unlock(&cs->mut);
                if (err) break;
            }
        } else if (tok != NULL && !strcmp(tok, "LOGS")) {
            int job_id = 0;
            char flag[16] = {0};
            int parsed = sscanf(buf, "LOGS %d %15s", &job_id, flag);
            if (parsed == 2 && !strcmp(flag, "-f")) {
                if (handle_follow_request(cs, client_id, user, job_id) < 0) break;
            } else if (parsed == 1) {
                char *out_buf = NULL;
                size_t out_len = 0;
                int found = (job_table_copy_output(job_id, &out_buf, &out_len) == 0);
                int err = 0;
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0) {
                    err = 1;
                } else if (!found) {
                    if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) err = 1;
                } else {
                    if (send_msg(cs->fd, "LOGS %d %zu", job_id, out_len) < 0) {
                        err = 1;
                    } else if (out_len > 0 && send_bytes(cs->fd, out_buf, out_len) < 0) {
                        err = 1;
                    }
                }
                pthread_mutex_unlock(&cs->mut);
                free(out_buf);
                if (err) break;
            }
        } else if (tok != NULL && !strcmp(tok, "FOLLOW")) {
            int job_id = 0;
            if (sscanf(buf, "FOLLOW %d", &job_id) == 1) {
                if (handle_follow_request(cs, client_id, user, job_id) < 0) break;
            }
        } else if (tok != NULL && !strcmp(tok, "UNFOLLOW")) {
            int job_id = 0;
            if (sscanf(buf, "UNFOLLOW %d", &job_id) == 1) {
                job_table_unfollow_job(job_id, client_id);
            }
        } else if (tok != NULL && !strcmp(tok, "CANCEL")) {
            int job_id = 0;
            if (sscanf(buf, "CANCEL %d", &job_id) == 1) {
                JobState old_state = INVALID;
                int target_worker_id = -1;
                WorkerSock *target_ws = NULL;
                ClientSock **log_subs = NULL;
                size_t log_sub_count = 0;
                char owner[256] = {0};
                int cancelled = 0;
                int found = 0;
                int released_holds = 0;
                pthread_mutex_lock(&queue->mut);
                pthread_mutex_lock(&job_table->mut);
                Job *job = job_table_get_locked(job_id);
                if (job) {
                    found = 1;
                    old_state = job->state;
                    snprintf(owner, sizeof(owner), "%s", job->user);
                    if (job->state == QUEUED) {
                        remove_job_id_locked(job_id);
                        job->state = CANCELLED;
                        job->worker_id = -1;
                        job->held_by_job_id = 0;
                        job->migrating = 0;
                        job->migrate_exclude_worker = -1;
                        job_detach_subscribers_locked(job, &log_subs, &log_sub_count);
                        released_holds = release_preemption_holds_locked(job_id);
                        cancelled = 1;
                    } else if (job->state == WAITING) {
                        job->state = CANCELLED;
                        job->worker_id = -1;
                        job->held_by_job_id = 0;
                        job->migrating = 0;
                        job->migrate_exclude_worker = -1;
                        job_detach_subscribers_locked(job, &log_subs, &log_sub_count);
                        cancelled = 1;
                    } else if (job->state == RUNNING) {
                        target_worker_id = job->worker_id;
                        job->state = CANCELLED;
                        job->worker_id = -1;
                        job->held_by_job_id = 0;
                        job->migrating = 0;
                        job->migrate_exclude_worker = -1;
                        job->cur_ram = 0;
                        job->running_notified = 0;
                        job->pending_finish = 0;
                        job_detach_subscribers_locked(job, &log_subs, &log_sub_count);
                        released_holds = release_preemption_holds_locked(job_id);
                        cancelled = 1;
                        pthread_mutex_lock(&worker_vec_mut);
                        for (size_t i = 0; i < worker_vec->size; i++) {
                            if (worker_vec->workers[i].id == target_worker_id) {
                                Worker *w = &worker_vec->workers[i];
                                if (w->state != DEAD) {
                                    w->jobs--;
                                    w->free_cores += job->cores;
                                    w->free_ram += job->ram;
                                    w->free_gpu += job->gpu;
                                }
                                if (w->sock) {
                                    target_ws = w->sock;
                                    worker_sock_retain(target_ws);
                                }
                                break;
                            }
                        }
                        pthread_mutex_unlock(&worker_vec_mut);
                    }
                }
                pthread_mutex_unlock(&job_table->mut);
                pthread_mutex_unlock(&queue->mut);
                int err = 0;
                if (cancelled) {
                    if (old_state == RUNNING && target_ws) {
                        pthread_mutex_lock(&target_ws->mut);
                        if (!target_ws->closed && target_ws->fd >= 0) {
                            if (send_msg(target_ws->fd, "CANCEL %d", job_id) < 0) {
                                shutdown(target_ws->fd, SHUT_RDWR);
                            }
                        }
                        pthread_mutex_unlock(&target_ws->mut);
                        worker_sock_release(target_ws);
                    }
                    pthread_mutex_lock(&cs->mut);
                    if (cs->closed || cs->fd < 0) {
                        err = 1;
                    } else if (send_msg(cs->fd, "CANCELLED %d", job_id) < 0) {
                        err = 1;
                    }
                    pthread_mutex_unlock(&cs->mut);
                    send_log_end_to_subs(log_subs, log_sub_count, job_id, CANCELLED);
                    if (old_state == RUNNING) {
                        log_line("SCHEDULER", "Job %d RUNNING -> CANCELLED (kill sent, requested by %s)",
                                 job_id, user);
                        send_to_user(owner, "EVENT Job %d RUNNING -> CANCELLED (requested by %s).",
                                     job_id, user);
                    } else {
                        char old_str[32];
                        job_state_to_str(old_state, old_str);
                        log_line("SCHEDULER", "Job %d %s -> CANCELLED (requested by %s)",
                                 job_id, old_str, user);
                        send_to_user(owner, "EVENT Job %d %s -> CANCELLED (requested by %s).",
                                     job_id, old_str, user);
                    }
                    cascade_cancel_dependents(job_id);
                    if (old_state == RUNNING || released_holds > 0) {
                        wakeup_scheduler();
                    }
                } else {
                    pthread_mutex_lock(&cs->mut);
                    if (cs->closed || cs->fd < 0) {
                        err = 1;
                    } else if (!found) {
                        if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) err = 1;
                    } else {
                        char old_str[32];
                        job_state_to_str(old_state, old_str);
                        if (send_msg(cs->fd, "ERROR Job %d cannot be cancelled (state: %s)",
                                     job_id, old_str) < 0) err = 1;
                    }
                    pthread_mutex_unlock(&cs->mut);
                }
                if (err) break;
            }
        }
    }
    job_table_unfollow_all(client_id);
    pthread_mutex_lock(&client_vec_mut);
    ClientSock *vec_cs = client_remove_by_id(client_vec, client_id);
    pthread_mutex_unlock(&client_vec_mut);
    shutdown(conn_sock, SHUT_RDWR);
    client_sock_close(cs);
    client_sock_release(vec_cs);
    client_sock_release(cs);
    log_line("SCHEDULER", "Client '%s' disconnected.", user);
    return NULL;
}

void send_log_chunk_to_subs(ClientSock **subs, size_t count, int job_id,
                            const char *data, size_t len) {
    if (!subs) return;
    for (size_t i = 0; i < count; i++) {
        ClientSock *cs = subs[i];
        pthread_mutex_lock(&cs->mut);
        if (!cs->closed && cs->fd >= 0) {
            if (send_msg(cs->fd, "LOG_CHUNK %d %zu", job_id, len) < 0 ||
                (len > 0 && send_bytes(cs->fd, data, len) < 0)) {
                shutdown(cs->fd, SHUT_RDWR);
            }
        }
        pthread_mutex_unlock(&cs->mut);
        client_sock_release(cs);
    }
    free(subs);
}

void send_log_end_to_subs(ClientSock **subs, size_t count, int job_id, JobState state) {
    if (!subs) return;
    char state_str[32];
    job_state_to_str(state, state_str);
    for (size_t i = 0; i < count; i++) {
        ClientSock *cs = subs[i];
        pthread_mutex_lock(&cs->mut);
        if (!cs->closed && cs->fd >= 0) {
            if (send_msg(cs->fd, "LOG_END %d %s", job_id, state_str) < 0) {
                shutdown(cs->fd, SHUT_RDWR);
            }
        }
        pthread_mutex_unlock(&cs->mut);
        client_sock_release(cs);
    }
    free(subs);
}

void send_to_user(const char *user, const char *fmt, ...) {
    char msg[MSG_MAX_LEN];
    va_list ap;
    va_start(ap, fmt);
    int len = vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    if (len < 0) return;
    size_t count = 0;
    pthread_mutex_lock(&client_vec_mut);
    ClientSock **socks = client_get_user_socks(client_vec, user, &count);
    pthread_mutex_unlock(&client_vec_mut);
    if (!socks) return;
    for (size_t i = 0; i < count; i++) {
        ClientSock *cs = socks[i];
        pthread_mutex_lock(&cs->mut);
        if (!cs->closed && cs->fd >= 0) {
            if (send_msg(cs->fd, "%s", msg) < 0) {
                shutdown(cs->fd, SHUT_RDWR);
            }
        }
        pthread_mutex_unlock(&cs->mut);
        client_sock_release(cs);
    }
    free(socks);
}

void wakeup_scheduler(void) {
    pthread_mutex_lock(&sched_mut);
    pthread_cond_signal(&sched_cond);
    pthread_mutex_unlock(&sched_mut);
}

void* scheduler_thread(void* arg) {
    (void)arg;
    while (1) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += 1;
        pthread_mutex_lock(&sched_mut);
        pthread_cond_timedwait(&sched_cond, &sched_mut, &ts);
        pthread_mutex_unlock(&sched_mut);
        run_schedule_pass();
    }
    return NULL;
}

void* heartbeat_thread(void* arg) {
    (void)arg;
    struct timespec ts = { .tv_sec = 0, .tv_nsec = 500000000L };
    while (1) {
        nanosleep(&ts, NULL);
        check_worker_heartbeats();
    }
    return NULL;
}

void* cron_thread(void* arg) {
    (void)arg;
    struct timespec ts = { .tv_sec = 0, .tv_nsec = 500000000L };
    while (1) {
        nanosleep(&ts, NULL);
        check_cron_jobs();
    }
    return NULL;
}

static int add_unique_user(char (*users)[256], size_t *count, const char *user) {
    for (size_t i = 0; i < *count; i++) {
        if (!strcmp(users[i], user)) return 0;
    }
    snprintf(users[*count], 256, "%s", user);
    (*count)++;
    return 1;
}

void notify_users_on_worker(int worker_id, const char *fmt, ...) {
    char msg[MSG_MAX_LEN];
    va_list ap;
    va_start(ap, fmt);
    int len = vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    if (len < 0) return;

    pthread_mutex_lock(&job_table->mut);
    size_t max_u = job_table->size;
    char (*users)[256] = max_u > 0 ? malloc(max_u * sizeof(*users)) : NULL;
    size_t user_count = 0;
    if (users) {
        for (size_t i = 0; i < job_table->size; i++) {
            Job *j = job_table->entries[i];
            if (j->state == RUNNING && j->worker_id == worker_id) {
                add_unique_user(users, &user_count, j->user);
            }
        }
    }
    pthread_mutex_unlock(&job_table->mut);

    for (size_t i = 0; i < user_count; i++) {
        send_to_user(users[i], "%s", msg);
    }
    free(users);
}

void rescue_worker_jobs(int worker_id) {
    pthread_mutex_lock(&queue->mut);
    pthread_mutex_lock(&job_table->mut);
    size_t max_n = job_table->size;
    RescuedJob *rescued = max_n > 0 ? malloc(max_n * sizeof(RescuedJob)) : NULL;
    char (*users)[256] = max_n > 0 ? malloc(max_n * sizeof(*users)) : NULL;
    size_t rescued_count = 0;
    size_t user_count = 0;
    int requeued_any = 0;
    if (rescued && users) {
        time_t now = time(NULL);
        for (size_t i = 0; i < job_table->size; i++) {
            Job *j = job_table->entries[i];
            if (j->state != RUNNING || j->worker_id != worker_id) continue;
            add_unique_user(users, &user_count, j->user);
            j->state = LOST;
            j->worker_id = -1;
            j->migrating = 0;
            j->migrate_exclude_worker = -1;
            j->cur_ram = 0;
            j->running_notified = 0;
            j->pending_finish = 0;
            if (release_preemption_holds_locked(j->job_id) > 0) {
                requeued_any = 1;
            }
            RescuedJob *r = &rescued[rescued_count++];
            r->job_id = j->job_id;
            r->attempts = j->attempts;
            r->log_subs = NULL;
            r->log_sub_count = 0;
            snprintf(r->user, sizeof(r->user), "%s", j->user);
            if (j->attempts >= MAX_JOB_ATTEMPTS) {
                j->state = FAILED_PERMANENT;
                snprintf(j->fail_reason, sizeof(j->fail_reason),
                         "Worker %d died; exceeded retry limit (%d attempts)",
                         worker_id, MAX_JOB_ATTEMPTS);
                job_detach_subscribers_locked(j, &r->log_subs, &r->log_sub_count);
                r->perm_failed = 1;
            } else {
                j->state = QUEUED;
                j->queued_at = now;
                j->peak_ram = 0;
                j->page_faults = 0;
                j->cpu_time = 0.0;
                requeue_job_id_locked(j->job_id);
                r->perm_failed = 0;
                requeued_any = 1;
            }
        }
    }
    pthread_mutex_unlock(&job_table->mut);
    pthread_mutex_unlock(&queue->mut);
    for (size_t i = 0; i < user_count; i++) {
        send_to_user(users[i], "EVENT WARNING: Worker %d DEAD.", worker_id);
    }
    for (size_t i = 0; i < rescued_count; i++) {
        if (rescued[i].perm_failed) {
            log_line("SCHEDULER", "Job %d RUNNING -> LOST -> FAILED_PERMANENT (exceeded %d attempts)",
                     rescued[i].job_id, MAX_JOB_ATTEMPTS);
            send_log_end_to_subs(rescued[i].log_subs, rescued[i].log_sub_count,
                                 rescued[i].job_id, FAILED_PERMANENT);
            send_to_user(rescued[i].user,
                         "EVENT Job %d FAILED_PERMANENT (exceeded %d retry attempts).",
                         rescued[i].job_id, MAX_JOB_ATTEMPTS);
            cascade_cancel_dependents(rescued[i].job_id);
        } else {
            log_line("SCHEDULER", "Job %d RUNNING -> LOST -> QUEUED (attempt %d)",
                     rescued[i].job_id, rescued[i].attempts);
            send_to_user(rescued[i].user,
                         "EVENT Job %d (attempt %d) moved back to QUEUED.",
                         rescued[i].job_id, rescued[i].attempts);
        }
    }

    free(rescued);
    free(users);

    if (requeued_any) {
        wakeup_scheduler();
    }
}

void check_worker_heartbeats(void) {
    pthread_mutex_lock(&worker_vec_mut);
    size_t n = worker_vec->size;
    if (n == 0) {
        pthread_mutex_unlock(&worker_vec_mut);
        return;
    }
    int *suspected_ids = malloc(n * sizeof(int));
    int *dead_ids = malloc(n * sizeof(int));
    WorkerSock **dead_socks = malloc(n * sizeof(WorkerSock *));
    size_t suspected_count = 0;
    size_t dead_count = 0;
    if (suspected_ids && dead_ids && dead_socks) {
        double now = monotonic_now();
        for (size_t i = 0; i < n; i++) {
            Worker *w = &worker_vec->workers[i];
            if (w->state == DEAD || w->sock == NULL) continue;
            double elapsed = now - w->last_heartbeat;
            if (elapsed >= HEARTBEAT_DEAD_SEC) {
                w->state = DEAD;
                w->missed_heartbeats = HEARTBEAT_DEAD_MISSES;
                w->jobs = 0;
                w->free_cores = w->cores;
                w->free_ram = w->ram;
                w->free_gpu = w->gpu;
                worker_cache_clear(w);
                dead_ids[dead_count] = w->id;
                dead_socks[dead_count] = w->sock;
                if (w->sock) worker_sock_retain(w->sock);
                dead_count++;
            } else if (elapsed >= HEARTBEAT_SUSPECT_SEC) {
                w->missed_heartbeats = 1 + (int)((elapsed - HEARTBEAT_SUSPECT_SEC) / HEARTBEAT_INTERVAL_SEC);
                if (w->state == ALIVE) {
                    w->state = SUSPECTED;
                    suspected_ids[suspected_count++] = w->id;
                }
            }
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    for (size_t i = 0; i < suspected_count; i++) {
        int wid = suspected_ids[i];
        log_line("SCHEDULER", "Worker %d ALIVE -> SUSPECTED (missed heartbeat)", wid);
        notify_users_on_worker(wid, "EVENT WARNING: Worker %d SUSPECTED (missed heartbeat).", wid);
    }
    for (size_t i = 0; i < dead_count; i++) {
        int wid = dead_ids[i];
        worker_sock_shutdown(dead_socks[i]);
        worker_sock_release(dead_socks[i]);
        log_line("SCHEDULER", "Worker %d -> DEAD (3 missed heartbeats)", wid);
        rescue_worker_jobs(wid);
    }
    free(suspected_ids);
    free(dead_ids);
    free(dead_socks);
}

static int cmp_cand_fifo(const void *pa, const void *pb) {
    const SchedCandidate *a = (const SchedCandidate *)pa;
    const SchedCandidate *b = (const SchedCandidate *)pb;
    return (a->job_id > b->job_id) - (a->job_id < b->job_id);
}

static int cmp_cand_prio(const void *pa, const void *pb) {
    const SchedCandidate *a = (const SchedCandidate *)pa;
    const SchedCandidate *b = (const SchedCandidate *)pb;
    if (a->eff_prio != b->eff_prio) {
        return (a->eff_prio > b->eff_prio) - (a->eff_prio < b->eff_prio);
    }
    return (a->job_id > b->job_id) - (a->job_id < b->job_id);
}

static int cmp_victim_desc(const void *pa, const void *pb) {
    const Job *a = *(const Job *const *)pa;
    const Job *b = *(const Job *const *)pb;
    if (a->prio != b->prio) {
        return (b->prio > a->prio) - (b->prio < a->prio);
    }
    return (b->job_id > a->job_id) - (b->job_id < a->job_id);
}

static int worker_job_cached(const Worker *w, const Job *job) {
    if (!job || job->is_path_cmd || job->bin_hash[0] == '\0') return 0;
    return worker_has_hash(w, job->bin_hash);
}

static int choose_worker(const Worker *a, const Worker *b, const Job *job) {
    int a_idle = (a->jobs == 0);
    int b_idle = (b->jobs == 0);
    if (a_idle != b_idle) {
        return !a_idle;
    }

    int a_cached = worker_job_cached(a, job);
    int b_cached = worker_job_cached(b, job);
    if (a_cached != b_cached) {
        return !a_cached;
    }

    if (fabs(a->cpu_load - b->cpu_load) < 1e-6) {
        return !(a->jobs < b->jobs);
    }
    return !(a->cpu_load < b->cpu_load);
}

static void format_worker_choice_reason(const Worker *chosen, const Worker *second,
                                        const Job *job, char *buf, size_t cap) {
    if (!second) {
        snprintf(buf, cap, "only qualifying worker: CPU %.1f%%, jobs %d",
                 chosen->cpu_load, chosen->jobs);
        return;
    }

    int c_idle = (chosen->jobs == 0);
    int s_idle = (second->jobs == 0);
    if (c_idle != s_idle) {
        snprintf(buf, cap, "chosen over %d: idle vs busy", second->id);
        return;
    }

    int c_cached = worker_job_cached(chosen, job);
    int s_cached = worker_job_cached(second, job);
    if (c_cached != s_cached) {
        snprintf(buf, cap, "chosen over %d: binary cached vs not cached, both %s",
                 second->id, c_idle ? "idle" : "busy");
        return;
    }

    if (fabs(chosen->cpu_load - second->cpu_load) < 1e-6) {
        snprintf(buf, cap, "chosen over %d: CPU %.1f%% vs %.1f%%, jobs %d vs %d",
                 second->id, chosen->cpu_load, second->cpu_load, chosen->jobs, second->jobs);
    } else {
        snprintf(buf, cap, "chosen over %d: CPU %.1f%% vs %.1f%%",
                 second->id, chosen->cpu_load, second->cpu_load);
    }
}

static int quota_skip_exists(const QuotaSkip *list, size_t count,
                             int skipped_job_id, int favored_job_id) {
    for (size_t i = 0; i < count; i++) {
        if (list[i].skipped_job_id == skipped_job_id &&
            list[i].favored_job_id == favored_job_id) {
            return 1;
        }
    }
    return 0;
}

static int get_cluster_total_cores_locked(void) {
    int total = 0;
    for (size_t i = 0; i < worker_vec->size; i++) {
        const Worker *w = &worker_vec->workers[i];
        if (w->state != DEAD && w->sock != NULL) {
            total += w->cores;
        }
    }
    return total;
}

static int get_user_running_cores_locked(const char *user) {
    int cores = 0;
    for (size_t i = 0; i < job_table->size; i++) {
        const Job *j = job_table->entries[i];
        if (j->state == RUNNING && !strcmp(j->user, user)) {
            cores += j->cores;
        }
    }
    return cores;
}

static int should_skip_for_quota_locked(const Job *job,
                                        const SchedCandidate *cands,
                                        size_t cand_count,
                                        size_t cur_idx,
                                        int *out_favored_job_id,
                                        char *out_favored_user,
                                        size_t user_cap) {
    int total_cores = get_cluster_total_cores_locked();
    if (total_cores <= 0) return 0;

    int user_cores = get_user_running_cores_locked(job->user);
    if ((long)user_cores * 2 <= (long)total_cores) return 0;

    for (size_t offset = 1; offset < cand_count; offset++) {
        size_t idx = (cur_idx + offset) % cand_count;
        Job *other = job_table_get_locked(cands[idx].job_id);
        if (!other || other->state != QUEUED || other->held_by_job_id != 0) continue;
        if (!strcmp(other->user, job->user)) continue;
        int other_cores = get_user_running_cores_locked(other->user);
        if ((long)other_cores * 2 <= (long)total_cores) {
            if (out_favored_job_id) *out_favored_job_id = other->job_id;
            if (out_favored_user && user_cap > 0) {
                snprintf(out_favored_user, user_cap, "%s", other->user);
            }
            return 1;
        }
    }
    return 0;
}

static int find_best_worker_locked(const Job *job, const Worker **out_second) {
    if (out_second) *out_second = NULL;

    int exclude_id = job->migrate_exclude_worker;
    int has_non_excluded = 0;
    if (exclude_id != -1) {
        for (size_t i = 0; i < worker_vec->size; i++) {
            const Worker *w = &worker_vec->workers[i];
            if (w->id == exclude_id) continue;
            if (w->state == ALIVE && w->sock != NULL &&
                w->free_cores >= job->cores &&
                w->free_ram >= job->ram &&
                w->free_gpu >= job->gpu) {
                has_non_excluded = 1;
                break;
            }
        }
    }

    int chosen_ind = -1;
    const Worker *chosen = NULL;
    const Worker *second = NULL;

    for (size_t i = 0; i < worker_vec->size; i++) {
        const Worker *w = &worker_vec->workers[i];
        if (w->state != ALIVE || w->sock == NULL) continue;
        if (w->free_cores < job->cores || w->free_ram < job->ram || w->free_gpu < job->gpu) continue;
        if (has_non_excluded && w->id == exclude_id) continue;

        if (chosen_ind == -1) {
            chosen_ind = (int)i;
            chosen = w;
        } else if (choose_worker(w, chosen, job) == 0) {
            chosen_ind = (int)i;
            second = chosen;
            chosen = w;
        } else if (second == NULL || choose_worker(w, second, job) == 0) {
            second = w;
        }
    }

    if (out_second) *out_second = second;
    return chosen_ind;
}

static int try_worker_preemption_locked(const Worker *w, const Job *job,
                                        Job ***out_victims, size_t *out_count) {
    if (w->state != ALIVE || w->sock == NULL) return 0;
    if (w->cores < job->cores || w->ram < job->ram || w->gpu < job->gpu) return 0;

    int avail_cores = w->free_cores;
    int avail_ram = w->free_ram;
    int avail_gpu = w->free_gpu;

    Job **pool = NULL;
    size_t pool_count = 0;
    size_t pool_cap = 0;
    int max_cores = avail_cores;
    int max_ram = avail_ram;
    int max_gpu = avail_gpu;

    for (size_t i = 0; i < job_table->size; i++) {
        Job *j = job_table->entries[i];
        if (j->state != RUNNING || j->worker_id != w->id || !j->preemptible || j->migrating) continue;
        if (pool_count == pool_cap) {
            size_t new_cap = (pool_cap == 0) ? 8 : (pool_cap * 2);
            Job **tmp = (Job **)realloc(pool, new_cap * sizeof(Job *));
            if (!tmp) {
                free(pool);
                error("scheduler: realloc error");
            }
            pool = tmp;
            pool_cap = new_cap;
        }
        pool[pool_count++] = j;
        max_cores += j->cores;
        max_ram += j->ram;
        max_gpu += j->gpu;
    }

    if (pool_count == 0 || max_cores < job->cores || max_ram < job->ram || max_gpu < job->gpu) {
        free(pool);
        return 0;
    }

    if (pool_count > 1) {
        qsort(pool, pool_count, sizeof(Job *), cmp_victim_desc);
    }

    Job **picked = (Job **)malloc(pool_count * sizeof(Job *));
    if (!picked) {
        free(pool);
        error("scheduler: malloc error");
    }
    size_t picked_count = 0;

    for (size_t i = 0; i < pool_count; i++) {
        if (avail_cores >= job->cores && avail_ram >= job->ram && avail_gpu >= job->gpu) break;
        Job *v = pool[i];
        int helps = (avail_cores < job->cores && v->cores > 0) ||
                    (avail_ram < job->ram && v->ram > 0) ||
                    (avail_gpu < job->gpu && v->gpu > 0);
        if (!helps) continue;
        picked[picked_count++] = v;
        avail_cores += v->cores;
        avail_ram += v->ram;
        avail_gpu += v->gpu;
    }
    free(pool);

    if (avail_cores < job->cores || avail_ram < job->ram || avail_gpu < job->gpu || picked_count == 0) {
        free(picked);
        return 0;
    }

    if (out_victims && out_count) {
        *out_victims = picked;
        *out_count = picked_count;
    } else {
        if (out_count) *out_count = picked_count;
        free(picked);
    }
    return 1;
}

static int find_preemption_plan_locked(const Job *job, Job ***out_victims, size_t *out_count) {
    *out_victims = NULL;
    *out_count = 0;

    int exclude_id = job->migrate_exclude_worker;
    int has_non_excluded = 0;
    if (exclude_id != -1) {
        for (size_t i = 0; i < worker_vec->size; i++) {
            const Worker *w = &worker_vec->workers[i];
            if (w->id == exclude_id) continue;
            if (try_worker_preemption_locked(w, job, NULL, NULL)) {
                has_non_excluded = 1;
                break;
            }
        }
    }

    int best_ind = -1;
    Job **best_victims = NULL;
    size_t best_count = 0;

    for (size_t i = 0; i < worker_vec->size; i++) {
        const Worker *w = &worker_vec->workers[i];
        if (has_non_excluded && w->id == exclude_id) continue;
        Job **victims = NULL;
        size_t vcount = 0;
        if (!try_worker_preemption_locked(w, job, &victims, &vcount)) continue;

        int better = 0;
        if (best_ind == -1) {
            better = 1;
        } else if (vcount < best_count) {
            better = 1;
        } else if (vcount == best_count &&
                   choose_worker(w, &worker_vec->workers[best_ind], job) == 0) {
            better = 1;
        }

        if (better) {
            free(best_victims);
            best_ind = (int)i;
            best_victims = victims;
            best_count = vcount;
        } else {
            free(victims);
        }
    }

    if (best_ind != -1) {
        *out_victims = best_victims;
        *out_count = best_count;
    }
    return best_ind;
}

void run_schedule_pass(void) {
    pthread_mutex_lock(&queue->mut);
    if (queue->size == 0) {
        pthread_mutex_unlock(&queue->mut);
        free(prev_quota_skips);
        prev_quota_skips = NULL;
        prev_quota_skip_count = 0;
        return;
    }
    pthread_mutex_lock(&job_table->mut);
    pthread_mutex_lock(&worker_vec_mut);

    time_t now = time(NULL);
    size_t max_cands = (size_t)queue->size;
    SchedCandidate *cands = (SchedCandidate *)malloc(max_cands * sizeof(SchedCandidate));
    PendingDispatch *dispatches = (PendingDispatch *)malloc(max_cands * sizeof(PendingDispatch));
    QuotaSkip *curr_skips = (QuotaSkip *)malloc(max_cands * sizeof(QuotaSkip));
    if (!cands || !dispatches || !curr_skips) {
        free(cands);
        free(dispatches);
        free(curr_skips);
        pthread_mutex_unlock(&worker_vec_mut);
        pthread_mutex_unlock(&job_table->mut);
        pthread_mutex_unlock(&queue->mut);
        error("scheduler: malloc error");
    }

    size_t cand_count = 0;
    for (int i = 0; i < queue->size; i++) {
        Job *j = job_table_get_locked(queue->job_ids[i]);
        if (!j || j->state != QUEUED) continue;
        cands[cand_count].job_id = j->job_id;
        cands[cand_count].eff_prio = (algo == 1) ? get_priority(j, now) : j->prio;
        cand_count++;
    }

    if (cand_count > 1) {
        qsort(cands, cand_count, sizeof(SchedCandidate),
              algo == 0 ? cmp_cand_fifo : cmp_cand_prio);
    }

    size_t dispatch_count = 0;
    size_t curr_skip_count = 0;
    int skipped_any = 0;

    for (size_t i = 0; i < cand_count; i++) {
        Job *job = job_table_get_locked(cands[i].job_id);
        if (!job || job->state != QUEUED) continue;
        if (job->held_by_job_id != 0) continue;

        int favored_id = -1;
        char favored_user[256] = {0};
        if (should_skip_for_quota_locked(job, cands, cand_count, i,
                                         &favored_id, favored_user, sizeof(favored_user))) {
            skipped_any = 1;
            if (!quota_skip_exists(curr_skips, curr_skip_count, job->job_id, favored_id)) {
                QuotaSkip *qs = &curr_skips[curr_skip_count++];
                qs->skipped_job_id = job->job_id;
                qs->favored_job_id = favored_id;
                snprintf(qs->skipped_user, sizeof(qs->skipped_user), "%s", job->user);
                snprintf(qs->favored_user, sizeof(qs->favored_user), "%s", favored_user);
            }
            continue;
        }

        const Worker *second = NULL;
        int worker_ind = find_best_worker_locked(job, &second);
        Job **victims = NULL;
        size_t victim_count = 0;

        if (worker_ind == -1 && cands[i].eff_prio == 1) {
            worker_ind = find_preemption_plan_locked(job, &victims, &victim_count);
        }

        if (worker_ind == -1) {
            free(victims);
            if (algo == 0) {
                break;
            }
            continue;
        }

        Worker *w = &worker_vec->workers[worker_ind];
        PendingDispatch *pd = &dispatches[dispatch_count++];
        memset(pd, 0, sizeof(*pd));

        if (victim_count > 0) {
            pd->victims = (PreemptedVictim *)malloc(victim_count * sizeof(PreemptedVictim));
            if (!pd->victims) {
                free(victims);
                error("scheduler: malloc error");
            }
            pd->victim_count = victim_count;
            for (size_t v = 0; v < victim_count; v++) {
                Job *vj = victims[v];
                pd->victims[v].job_id = vj->job_id;
                snprintf(pd->victims[v].user, sizeof(pd->victims[v].user), "%s", vj->user);

                w->free_cores += vj->cores;
                w->free_ram += vj->ram;
                w->free_gpu += vj->gpu;
                w->jobs--;

                vj->state = QUEUED;
                vj->worker_id = -1;
                if (vj->attempts > 0) vj->attempts--;
                vj->queued_at = now;
                vj->running_notified = 0;
                vj->pending_finish = 0;
                vj->cur_ram = 0;
                vj->peak_ram = 0;
                vj->page_faults = 0;
                vj->cpu_time = 0.0;
                vj->held_by_job_id = job->job_id;
                requeue_job_id_locked(vj->job_id);
            }
            snprintf(pd->reason, sizeof(pd->reason), "preempted %zu job(s)", victim_count);
            free(victims);
        } else {
            format_worker_choice_reason(w, second, job, pd->reason, sizeof(pd->reason));
        }

        w->free_cores -= job->cores;
        w->free_ram -= job->ram;
        w->free_gpu -= job->gpu;
        w->jobs++;

        pd->ws = w->sock;
        worker_sock_retain(pd->ws);
        pd->worker_id = w->id;
        pd->eff_prio = cands[i].eff_prio;

        remove_job_id_locked(job->job_id);
        job->state = RUNNING;
        job->worker_id = w->id;
        job->attempts++;
        job->running_notified = 0;
        job->pending_finish = 0;
        job->migrate_exclude_worker = -1;

        pd->dispatch = job_make_dispatch(job);
        job_dispatch_copy_ckpt_locked(&pd->dispatch, job);
    }

    pthread_mutex_unlock(&worker_vec_mut);
    pthread_mutex_unlock(&job_table->mut);
    pthread_mutex_unlock(&queue->mut);
    free(cands);

    for (size_t k = 0; k < curr_skip_count; k++) {
        QuotaSkip *qs = &curr_skips[k];
        if (!quota_skip_exists(prev_quota_skips, prev_quota_skip_count,
                               qs->skipped_job_id, qs->favored_job_id)) {
            log_line("SCHEDULER", "Skipping Job %d (user %s, quota exceeded) in favor of Job %d (user %s)",
                     qs->skipped_job_id, qs->skipped_user, qs->favored_job_id, qs->favored_user);
        }
    }
    free(prev_quota_skips);
    if (curr_skip_count > 0) {
        prev_quota_skips = curr_skips;
        prev_quota_skip_count = curr_skip_count;
    } else {
        free(curr_skips);
        prev_quota_skips = NULL;
        prev_quota_skip_count = 0;
    }

    for (size_t k = 0; k < dispatch_count; k++) {
        PendingDispatch *pd = &dispatches[k];
        for (size_t v = 0; v < pd->victim_count; v++) {
            log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (preempted on Worker %d by Job %d)",
                     pd->victims[v].job_id, pd->worker_id, pd->dispatch.job_id);
        }
        if (algo == 0) {
            log_line("SCHEDULER", "Job %d -> Worker %d (FIFO, %s)",
                     pd->dispatch.job_id, pd->worker_id, pd->reason);
        } else {
            log_line("SCHEDULER", "Job %d -> Worker %d (PRIORITY, effective prio %d, %s)",
                     pd->dispatch.job_id, pd->worker_id, pd->eff_prio, pd->reason);
        }
        log_line("SCHEDULER", "Job %d QUEUED -> RUNNING (Worker %d)",
                 pd->dispatch.job_id, pd->worker_id);
        send_job_to_worker(pd->ws, pd->worker_id, pd->dispatch, pd->victims, pd->victim_count, 0, 1);
        free(pd->victims);
    }
    free(dispatches);

    if (dispatch_count > 0 && skipped_any) {
        wakeup_scheduler();
    }
}

void worker_send_failure(int worker_id, JobDispatch job) {
    (void)job;
    int became_dead = 0;
    WorkerSock *ws = NULL;
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            Worker *w = &worker_vec->workers[i];
            if (w->state != DEAD) {
                w->state = DEAD;
                w->jobs = 0;
                w->free_cores = w->cores;
                w->free_ram = w->ram;
                w->free_gpu = w->gpu;
                worker_cache_clear(w);
                ws = w->sock;
                if (ws) worker_sock_retain(ws);
                became_dead = 1;
            }
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    if (became_dead) {
        worker_sock_shutdown(ws);
        worker_sock_release(ws);
        log_line("SCHEDULER", "Worker %d -> DEAD (send failed)", worker_id);
        rescue_worker_jobs(worker_id);
    }
}

void send_job_to_worker(WorkerSock *ws, int worker_id, JobDispatch job,
                        const PreemptedVictim *victims, size_t victim_count,
                        int force_send, int notify_running) {
    int use_cache = (!job.is_path_cmd && job.bin_hash[0] != '\0');
    int already_cached = (use_cache && !force_send) ? worker_has_hash_by_id(worker_id, job.bin_hash) : 0;

    FILE *fp = NULL;
    size_t file_size = 0;
    if (use_cache && !already_cached) {
        struct stat st;
        if (stat(job.bin, &st) == 0 && S_ISREG(st.st_mode)) {
            fp = fopen(job.bin, "rb");
            if (fp != NULL) {
                file_size = (size_t)st.st_size;
            }
        }
        if (!fp) {
            use_cache = 0;
            file_size = 0;
        }
    }

    int failed = 0;
    int aborted = 0;
    int sent_ckpt = 0;
    int sent_full_cached = 0;
    int sent_cache_hit = 0;

    pthread_mutex_lock(&ws->mut);
    if (ws->closed || ws->fd < 0) {
        failed = 1;
    } else {
        for (size_t v = 0; v < victim_count; v++) {
            if (send_msg(ws->fd, "PREEMPT %d", victims[v].job_id) < 0) {
                shutdown(ws->fd, SHUT_RDWR);
                failed = 1;
                break;
            }
        }
        if (!failed) {
            if (!job_table_is_dispatch_active(job.job_id, worker_id, job.attempt)) {
                aborted = 1;
            } else {
                if (job.ckpt_data != NULL && job.ckpt_size > 0) {
                    if (send_msg(ws->fd, "CHECKPOINT %d %zu", job.job_id, job.ckpt_size) < 0 ||
                        send_bytes(ws->fd, job.ckpt_data, job.ckpt_size) < 0) {
                        shutdown(ws->fd, SHUT_RDWR);
                        failed = 1;
                    } else {
                        sent_ckpt = 1;
                    }
                }
                if (!failed) {
                    if (use_cache) {
                        if (already_cached) {
                            if (send_msg(ws->fd, "JOB_CACHED %d %s %d %d %d %d %s %s 0",
                                         job.job_id, job.bin, job.cores, job.ram,
                                         job.time, job.gpu, job.user, job.bin_hash) < 0) {
                                shutdown(ws->fd, SHUT_RDWR);
                                failed = 1;
                            } else {
                                sent_cache_hit = 1;
                            }
                        } else {
                            if (send_msg(ws->fd, "JOB_CACHED %d %s %d %d %d %d %s %s %zu",
                                         job.job_id, job.bin, job.cores, job.ram,
                                         job.time, job.gpu, job.user, job.bin_hash, file_size) < 0) {
                                shutdown(ws->fd, SHUT_RDWR);
                                failed = 1;
                            } else if (fp != NULL && file_size > 0) {
                                char chunk[MSG_MAX_LEN];
                                size_t rem = file_size;
                                while (rem > 0) {
                                    size_t to_read = rem < sizeof(chunk) ? rem : sizeof(chunk);
                                    size_t got = fread(chunk, 1, to_read, fp);
                                    if (got == 0 || send_bytes(ws->fd, chunk, got) < 0) {
                                        shutdown(ws->fd, SHUT_RDWR);
                                        failed = 1;
                                        break;
                                    }
                                    rem -= got;
                                }
                            }
                            if (!failed) {
                                sent_full_cached = 1;
                            }
                        }
                    } else {
                        if (send_msg(ws->fd, "JOB %d %s %d %d %d %d %s 0",
                                     job.job_id, job.bin, job.cores, job.ram,
                                     job.time, job.gpu, job.user) < 0) {
                            shutdown(ws->fd, SHUT_RDWR);
                            failed = 1;
                        }
                    }
                }
            }
        }
    }
    pthread_mutex_unlock(&ws->mut);
    if (fp) fclose(fp);
    worker_sock_release(ws);

    for (size_t v = 0; v < victim_count; v++) {
        send_to_user(victims[v].user, "EVENT Job %d preempted on Worker %d and moved back to QUEUED.",
                     victims[v].job_id, worker_id);
    }

    if (aborted) {
        release_preemption_holds(job.job_id);
        job_dispatch_free(&job);
        return;
    }
    if (failed) {
        worker_send_failure(worker_id, job);
        release_preemption_holds(job.job_id);
    } else {
        if (sent_ckpt) {
            log_line("SCHEDULER", "Job %d: sent checkpoint (%zu bytes) -> Worker %d",
                     job.job_id, job.ckpt_size, worker_id);
        }
        if (sent_full_cached) {
            worker_cache_add_by_id(worker_id, job.bin_hash);
            log_line("SCHEDULER", "Job %d: sent %s (%zu bytes, sha256 %.8s...) -> Worker %d",
                     job.job_id, job.bin, file_size, job.bin_hash, worker_id);
        } else if (sent_cache_hit) {
            log_line("SCHEDULER", "Job %d: %s already cached (sha256 %.8s...) on Worker %d, not sending",
                     job.job_id, job.bin, job.bin_hash, worker_id);
        }
        release_preemption_holds(job.job_id);
        if (notify_running && job_table_should_notify_running(job.job_id, worker_id, job.attempt)) {
            if (job.attempt > 1) {
                send_to_user(job.user, "EVENT Job %d (attempt %d) RUNNING on Worker %d.",
                             job.job_id, job.attempt, worker_id);
            } else {
                send_to_user(job.user, "EVENT Job %d RUNNING on Worker %d.",
                             job.job_id, worker_id);
            }
            JobState final_state;
            char reason[256];
            if (job_table_mark_running_notified(job.job_id, worker_id, job.attempt,
                                                &final_state, reason, sizeof(reason))) {
                if (final_state == COMPLETED) {
                    send_to_user(job.user, "EVENT Job %d COMPLETED successfully.", job.job_id);
                } else if (final_state == FAILED) {
                    send_to_user(job.user, "EVENT Job %d FAILED. Reason: %s", job.job_id, reason);
                }
            }
        }
    }
    job_dispatch_free(&job);
}

void release_worker_resources(int worker_id, JobDispatch job) {
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            Worker *w = &worker_vec->workers[i];
            if (w->state != DEAD) {
                w->jobs--;
                w->free_cores += job.cores;
                w->free_ram += job.ram;
                w->free_gpu += job.gpu;
            }
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
}