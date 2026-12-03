#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <stdint.h>
#include <errno.h>
#include <stdatomic.h>
#include <assert.h>

#define NUM_WORKERS 4
#define TIMER_INTERVAL_MS 50
#define MAX_JOBS 500
#define NS_PER_MS 1000000ULL

struct job {
    struct job *next;
    int id;
    uint64_t delta_ns;
    uint64_t due_ns;
};

static struct job *delta_queue, *job_queue, *ready_tail;
static pthread_mutex_t job_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
static sem_t job_queue_count;
static pthread_t timer_thread, workers[NUM_WORKERS];
static int timer_running, workers_running;
static uint64_t last_time_ns;


static atomic_int runs[MAX_JOBS + 1], early, active, completed;
static int simulate_work;

static void check(int ok)
{
    if (!ok) {
        fprintf(stderr, "System call or thread operation failed\n");
        exit(EXIT_FAILURE);
    }
}

static uint64_t get_time_ns(void)
{
    struct timespec ts;
    check(clock_gettime(CLOCK_MONOTONIC, &ts) == 0);
    return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

static void sleep_ms(unsigned int ms)
{
    struct timespec ts = {ms / 1000, (ms % 1000) * 1000000L};
    while (nanosleep(&ts, &ts) != 0)
        check(errno == EINTR);
}

static void initialize_job_queue(void)
{
    check(sem_init(&job_queue_count, 0, 0) == 0);
}


static void advance_time_locked(uint64_t elapsed)
{
    while (delta_queue && elapsed >= delta_queue->delta_ns) {
        struct job *job = delta_queue;
        elapsed -= job->delta_ns;
        delta_queue = job->next;
        job->delta_ns = 0;
        job->next = NULL;
        if (ready_tail)
            ready_tail->next = job;
        else
            job_queue = job;
        ready_tail = job;
        check(sem_post(&job_queue_count) == 0);
    }
    if (delta_queue)
        delta_queue->delta_ns -= elapsed;
}

static void update_time_locked(uint64_t now)
{
    advance_time_locked(now - last_time_ns);
    last_time_ns = now;
}

static void enqueue_job(int id, unsigned int delay_ms)
{
    struct job *job = malloc(sizeof(*job));
    check(job != NULL);
    job->id = id;
    job->delta_ns = (uint64_t)delay_ms * NS_PER_MS;

    pthread_mutex_lock(&job_queue_mutex);
    uint64_t now = get_time_ns();
    job->due_ns = now + job->delta_ns;
    if (timer_running)
        update_time_locked(now);

    struct job **link = &delta_queue;
    while (*link && job->delta_ns >= (*link)->delta_ns) {
        job->delta_ns -= (*link)->delta_ns;
        link = &(*link)->next;
    }
    job->next = *link;
    if (*link)
        (*link)->delta_ns -= job->delta_ns;
    *link = job;
    if (timer_running)
        advance_time_locked(0); /* Release zero-delay jobs immediately. */
    pthread_mutex_unlock(&job_queue_mutex);
}

static void *timer_function(void *arg)
{
    (void)arg;
    while(1) {
        sleep_ms(TIMER_INTERVAL_MS);
        pthread_mutex_lock(&job_queue_mutex);
        if (!timer_running) {
            pthread_mutex_unlock(&job_queue_mutex);
            return NULL;
        }
        update_time_locked(get_time_ns());
        pthread_mutex_unlock(&job_queue_mutex);
    }
}

static void process_job(struct job *job)
{
    atomic_fetch_add(&runs[job->id], 1);

    uint64_t now = get_time_ns();

    if (now < job->due_ns)
        atomic_fetch_add(&early, 1);

    atomic_fetch_add(&active, 1);

    if (simulate_work)
        sleep_ms(500);

    atomic_fetch_add(&completed, 1);
    atomic_fetch_sub(&active, 1);
}

static void *thread_function(void *arg)
{
    (void)arg;
    while(1) {
        while (sem_wait(&job_queue_count) != 0)
            check(errno == EINTR);
        pthread_mutex_lock(&job_queue_mutex);
        struct job *job = job_queue;
        if (!job) {
            int running = workers_running;
            pthread_mutex_unlock(&job_queue_mutex);
            if (!running)
                return NULL;
            continue;
        }
        job_queue = job->next;
        if (!job_queue)
            ready_tail = NULL;
        pthread_mutex_unlock(&job_queue_mutex);
        process_job(job);
        free(job);
    }
}

static void start_system(void)
{
    workers_running = timer_running = 1;
    last_time_ns = get_time_ns();
    for (int i = 0; i < NUM_WORKERS; i++)
        check(pthread_create(&workers[i], NULL, thread_function, NULL) == 0);
    check(pthread_create(&timer_thread, NULL, timer_function, NULL) == 0);
}

static void shutdown_system(void)
{
    pthread_mutex_lock(&job_queue_mutex);
    timer_running = 0;
    pthread_mutex_unlock(&job_queue_mutex);
    check(pthread_join(timer_thread, NULL) == 0);

    pthread_mutex_lock(&job_queue_mutex);
    workers_running = 0;
    pthread_mutex_unlock(&job_queue_mutex);
    for (int i = 0; i < NUM_WORKERS; i++)
        check(sem_post(&job_queue_count) == 0);
    for (int i = 0; i < NUM_WORKERS; i++)
        check(pthread_join(workers[i], NULL) == 0);

    while (delta_queue) {
        struct job *job = delta_queue;
        delta_queue = job->next;
        free(job);
    }
}

static void advance_time(unsigned int ms)
{
    advance_time_locked((uint64_t)ms * NS_PER_MS);
}

static void expect_job(int id, unsigned int delta_ms)
{
    assert(delta_queue && delta_queue->id == id);
    assert(delta_queue->delta_ns == (uint64_t)delta_ms * NS_PER_MS);
    printf("  Job %d: %llu ms\n", delta_queue->id,
           (unsigned long long)(delta_queue->delta_ns / NS_PER_MS));
    struct job *job = delta_queue;
    delta_queue = job->next;
    free(job);
}

static void expect_ready(int id)
{
    assert(job_queue && job_queue->id == id);
    struct job *job = job_queue;
    job_queue = job->next;
    if (!job_queue)
        ready_tail = NULL;
    check(sem_trywait(&job_queue_count) == 0);
    free(job);
}

static void reset_counters(void)
{
    for (int i = 0; i <= MAX_JOBS; i++)
        atomic_store(&runs[i], 0);
    atomic_store(&early, 0);
    atomic_store(&active, 0);
    atomic_store(&completed, 0);
}

static void expect_completed(int count)
{
    assert(atomic_load(&completed) == count);
    assert(atomic_load(&early) == 0 && atomic_load(&active) == 0);
    for (int i = 1; i <= count; i++)
        assert(atomic_load(&runs[i]) == 1);
    assert(!job_queue && !delta_queue && !ready_tail);
}

static void test_order(void)
{
    puts("\nTC-1.1: Ascending delays (manual time)");
    enqueue_job(1, 100); enqueue_job(2, 250); enqueue_job(3, 500);
    expect_job(1, 100); expect_job(2, 150); expect_job(3, 250);
    enqueue_job(1, 100); enqueue_job(2, 250); enqueue_job(3, 500);
    advance_time(100); expect_ready(1);
    advance_time(150); expect_ready(2);
    advance_time(250); expect_ready(3);
    puts("TC-1.1: PASS");

    puts("\nTC-1.2: Out-of-order and tied delays (manual time)");
    enqueue_job(1, 400); enqueue_job(2, 100);
    enqueue_job(3, 250); enqueue_job(4, 100);
    expect_job(2, 100); expect_job(4, 0);
    expect_job(3, 150); expect_job(1, 150);
    enqueue_job(1, 400); enqueue_job(2, 100);
    enqueue_job(3, 250); enqueue_job(4, 100);
    advance_time(99); assert(!job_queue);
    advance_time(1); expect_ready(2); expect_ready(4);
    advance_time(150); expect_ready(3);
    advance_time(150); expect_ready(1);
    puts("TC-1.2: PASS");

    puts("\nTC-1.3: Zero delay (manual time)");
    enqueue_job(1, 0); advance_time(0); expect_ready(1);
    puts("  Empty queue: zero-delay job released");
    enqueue_job(1, 100); enqueue_job(2, 0);
    advance_time(0); expect_ready(2);
    puts("  Active queue: zero-delay job released; remaining delta:");
    expect_job(1, 100);
    puts("TC-1.3: PASS (manual time)");
}

static void test_time(void)
{
    puts("\nTC-2.1: Batch expiration (advance 250 ms)");
    enqueue_job(1, 100); enqueue_job(2, 150);
    enqueue_job(3, 200); enqueue_job(4, 600);
    advance_time(250);
    expect_ready(1); expect_ready(2); expect_ready(3);
    assert(!job_queue);
    puts("  Released jobs: 1, 2, 3; remaining delta:");
    expect_job(4, 350);
    puts("TC-2.1: PASS");

    puts("\nTC-2.2: Small time steps (50 ms)");
    enqueue_job(1, 120); enqueue_job(2, 300); enqueue_job(3, 500);
    for (int ms = 50; ms <= 500; ms += 50) {
        advance_time(50);
        if (ms == 150) {
            expect_ready(1);
            printf("  Job 1 released at %d ms (simulated)\n", ms);
        }
        if (ms == 300) {
            expect_ready(2);
            printf("  Job 2 released at %d ms (simulated)\n", ms);
        }
        if (ms == 500) {
            expect_ready(3);
            printf("  Job 3 released at %d ms (simulated)\n", ms);
        }
        assert(!job_queue);
    }
    assert(!delta_queue);
    puts("TC-2.2: PASS");
    puts("\nTC-2.3: Empty queue");
    advance_time(100);
    assert(!delta_queue && !job_queue);
    puts("  Both queues remain empty");
    puts("TC-2.3: PASS");
}

static void test_workers(void)
{
    puts("\nTC-3.1: Stress test");
    reset_counters(); start_system();
    for (int i = 1; i <= MAX_JOBS; i++)
        enqueue_job(i, (i * 37) % 500);
    sleep_ms(2000);
    shutdown_system();
    int missing = 0, duplicates = 0;
    for (int i = 1; i <= MAX_JOBS; i++) {
        int count = atomic_load(&runs[i]);
        missing += count == 0;
        duplicates += count > 1;
    }
    printf("  Workers: %d | Submitted: %d | Completed: %d\n",
           NUM_WORKERS, MAX_JOBS, atomic_load(&completed));
    printf("  Missing: %d | Duplicates: %d | Early: %d\n",
           missing, duplicates, atomic_load(&early));
    expect_completed(MAX_JOBS);
    puts("TC-3.1: PASS");

    puts("\nTC-3.2: Worker waiting");
    reset_counters();
    start_system();
    sleep_ms(200);
    printf("  Completed before submission: %d\n", atomic_load(&completed));
    assert(atomic_load(&completed) == 0 && atomic_load(&active) == 0);
    enqueue_job(1, 0);
    sleep_ms(200);
    shutdown_system(); expect_completed(1);
    printf("  Completed after submission: %d\n", atomic_load(&completed));
    puts("TC-3.2: PASS (blocking sem_wait and wakeup)");
}

static void test_shutdown(void)
{
    reset_counters(); start_system();
    puts("\nTC-3.3: Shutdown with pending jobs");
    enqueue_job(1, 0); enqueue_job(2, 5000); enqueue_job(3, 10000);
    sleep_ms(200);
    shutdown_system(); expect_completed(1);
    assert(!atomic_load(&runs[2]) && !atomic_load(&runs[3]));
    printf("  Executions: J1=%d J2=%d J3=%d\n",
           atomic_load(&runs[1]), atomic_load(&runs[2]), atomic_load(&runs[3]));
    puts("TC-3.3: Pending jobs PASS");

    puts("\nTC-3.3: Shutdown with active and ready jobs");
    reset_counters(); simulate_work = 1; start_system();
    for (int i = 1; i <= 8; i++) enqueue_job(i, 0);
    sleep_ms(100);
    pthread_mutex_lock(&job_queue_mutex);
    int ready = 0;
    for (struct job *job = job_queue; job; job = job->next)
        ready++;
    printf("  Before shutdown: active=%d ready=%d\n",
           atomic_load(&active), ready);
    assert(job_queue && atomic_load(&active) > 0);
    pthread_mutex_unlock(&job_queue_mutex);
    shutdown_system(); simulate_work = 0;
    expect_completed(8);
    printf("  After shutdown: completed=%d active=%d\n",
           atomic_load(&completed), atomic_load(&active));
    puts("TC-3.3: Active and ready jobs PASS");
}

int main(void)
{
    initialize_job_queue();
    test_order();
    test_time();
    test_workers();
    test_shutdown();
    check(sem_destroy(&job_queue_count) == 0);
    check(pthread_mutex_destroy(&job_queue_mutex) == 0);
    puts("All tests passed");
    return 0;
}
