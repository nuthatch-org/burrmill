// LD_PRELOAD CPU sampler for hosts where perf is refused (kernel.perf_event_paranoid=3).
// Every thread gets a POSIX timer on its own CPU clock; each expiry records the interrupted
// instruction pointer. At exit the samples and /proc/self/maps are written to $SAMPLER_OUT.
//
//     gcc -O2 -shared -fPIC -o sampler.so sampler.c -ldl -lpthread -lrt
//
// Self time only, no call stacks. A signal that falls due inside the kernel is delivered on return,
// so system time (page faults, reads) is charged to the user instruction that caused it.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/syscall.h>
#include <time.h>
#include <ucontext.h>
#include <unistd.h>

#define PERIOD_NS 10000000L // 10 ms of one thread's CPU time
#define CAPACITY (1u << 22)

static uintptr_t pcs[CAPACITY];
static uint32_t weights[CAPACITY];
static atomic_uint used;

static void on_tick(int sig, siginfo_t *info, void *context) {
    (void)sig;
    unsigned i = atomic_fetch_add(&used, 1);
    if (i >= CAPACITY) return;
    pcs[i] = (uintptr_t)((ucontext_t *)context)->uc_mcontext.gregs[REG_RIP];
    weights[i] = 1 + (uint32_t)info->si_overrun; // expiries the tick coalesced
}

static timer_t arm(void) {
    struct sigevent event = {0};
    event.sigev_notify = SIGEV_THREAD_ID;
    event.sigev_signo = SIGPROF;
    event._sigev_un._tid = (pid_t)syscall(SYS_gettid);
    timer_t timer = 0;
    if (timer_create(CLOCK_THREAD_CPUTIME_ID, &event, &timer) != 0) {
        perror("sampler: timer_create");
        _exit(70);
    }
    struct itimerspec spec = {{0, PERIOD_NS}, {0, PERIOD_NS}};
    timer_settime(timer, 0, &spec, NULL);
    return timer;
}

struct start {
    void *(*run)(void *);
    void *arg;
};

static void disarm(void *timer) { timer_delete((timer_t)timer); }

static void *trampoline(void *raw) {
    struct start s = *(struct start *)raw;
    free(raw);
    void *result;
    pthread_cleanup_push(disarm, (void *)arm());
    result = s.run(s.arg);
    pthread_cleanup_pop(1);
    return result;
}

int pthread_create(pthread_t *thread, const pthread_attr_t *attr, void *(*run)(void *), void *arg) {
    static int (*real)(pthread_t *, const pthread_attr_t *, void *(*)(void *), void *);
    if (!real) real = dlsym(RTLD_NEXT, "pthread_create");
    struct start *s = malloc(sizeof *s);
    s->run = run;
    s->arg = arg;
    return real(thread, attr, trampoline, s);
}

__attribute__((constructor)) static void start(void) {
    struct sigaction action = {0};
    action.sa_sigaction = on_tick;
    action.sa_flags = SA_SIGINFO | SA_RESTART;
    sigaction(SIGPROF, &action, NULL);
    arm();
}

__attribute__((destructor)) static void finish(void) {
    signal(SIGPROF, SIG_IGN);
    const char *path = getenv("SAMPLER_OUT");
    FILE *out = path ? fopen(path, "w") : NULL;
    if (!out) return;
    FILE *maps = fopen("/proc/self/maps", "r");
    char line[4096];
    while (maps && fgets(line, sizeof line, maps)) fprintf(out, "M %s", line);
    if (maps) fclose(maps);
    unsigned n = atomic_load(&used);
    if (n > CAPACITY) fprintf(out, "DROPPED %u\n", n - CAPACITY), n = CAPACITY;
    for (unsigned i = 0; i < n; i++) fprintf(out, "S %lx %u\n", pcs[i], weights[i]);
    fclose(out);
}
