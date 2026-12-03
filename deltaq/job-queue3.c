#include "deltaq.h"
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <errno.h>

#include <signal.h>

#define TIMER_SIGNAL SIGUSR1

struct job *delta_queue, *job_queue, *ready_tail;
pthread_mutex_t job_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
sem_t job_queue_count;
static pthread_t timer_thread, workers[NUM_WORKERS];
static int timer_running, workers_running;
static uint64_t last_time_ms;
static timer_t job_timer;
static sigset_t timer_signals, old_mask;

void check(int ok)
{
    if (!ok) {
        fprintf(stderr, "System call or thread operation failed\n");
        exit(EXIT_FAILURE);
    }
}

uint64_t get_time_ns(void)
{
    struct timespec ts;
    check(clock_gettime(CLOCK_MONOTONIC, &ts) == 0);
    return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

uint64_t get_time_ms(void)
{
    return get_time_ns() / NS_PER_MS;
}

void sleep_ms(unsigned int ms)
{
    struct timespec ts = {ms / 1000, (ms % 1000) * 1000000L};
    while (nanosleep(&ts, &ts) != 0)
        check(errno == EINTR);
}

void initialize_job_queue(void)
{
    check(sem_init(&job_queue_count, 0, 0) == 0);
}
void advance_time_locked(uint64_t elapsed)
{
    while (delta_queue && elapsed >= delta_queue->delta_ms) {
        struct job *job = delta_queue;
        elapsed -= job->delta_ms;
        delta_queue = job->next;
        job->delta_ms = 0;
        job->next = NULL;
        if (ready_tail)
            ready_tail->next = job;
        else
            job_queue = job;
        ready_tail = job;
        check(sem_post(&job_queue_count) == 0);
    }
    if (delta_queue)
        delta_queue->delta_ms -= elapsed;
}

static void update_time_locked(uint64_t now)
{
    advance_time_locked(now - last_time_ms);
    last_time_ms = now;
}


static void arm_timer_locked(void)
{
    struct itimerspec spec = {0};
    if (delta_queue) {
        uint64_t due = last_time_ms + delta_queue->delta_ms;
        spec.it_value.tv_sec = due / 1000;
        spec.it_value.tv_nsec = (due % 1000) * 1000000L;
    }
    check(timer_settime(job_timer, TIMER_ABSTIME, &spec, NULL) == 0);
}

void enqueue_job(int id, unsigned int delay_ms)
{
    struct job *job = malloc(sizeof(*job));
    check(job != NULL);
    job->id = id;
    pthread_mutex_lock(&job_queue_mutex);

    uint64_t now_ns = get_time_ns();
    uint64_t now = now_ns / NS_PER_MS;
    job->due_ns = now_ns + (uint64_t)delay_ms * NS_PER_MS;
    job->delta_ms = delay_ms;
    if (timer_running && delay_ms && now_ns % NS_PER_MS)
        job->delta_ms++;
    job->due_ms = now + job->delta_ms;
    if (timer_running)
        update_time_locked(now);

    struct job *curr = delta_queue;
    struct job *prev = NULL;
    while (curr && job->delta_ms >= curr->delta_ms) {
        job->delta_ms -= curr->delta_ms;
        prev = curr;
        curr = curr->next;
    }
    job->next = curr;
    if (curr)
        curr->delta_ms -= job->delta_ms;
    if (prev)
        prev->next = job;
    else
        delta_queue = job;

    if (timer_running) {
        advance_time_locked(0);
        arm_timer_locked();
    }
    pthread_mutex_unlock(&job_queue_mutex);
}
static void *timer_function(void *arg)
{
    (void)arg;
    while (1) {
        int signo;
        check(sigwait(&timer_signals, &signo) == 0);
        pthread_mutex_lock(&job_queue_mutex);
        if (!timer_running) {
            pthread_mutex_unlock(&job_queue_mutex);
            return NULL;
        }
        update_time_locked(get_time_ms());
        arm_timer_locked();
        pthread_mutex_unlock(&job_queue_mutex);
    }
}

static void *thread_function(void *arg)
{
    (void)arg;
    while (1) {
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

void start_system(void)
{
    sigemptyset(&timer_signals);
    sigaddset(&timer_signals, TIMER_SIGNAL);
    check(pthread_sigmask(SIG_BLOCK, &timer_signals, &old_mask) == 0);
    struct sigevent event = {0};
    event.sigev_notify = SIGEV_SIGNAL;
    event.sigev_signo = TIMER_SIGNAL;
    check(timer_create(CLOCK_MONOTONIC, &event, &job_timer) == 0);
    workers_running = timer_running = 1;
    last_time_ms = get_time_ms();
    arm_timer_locked();
    for (int i = 0; i < NUM_WORKERS; i++)
        check(pthread_create(&workers[i], NULL, thread_function, NULL) == 0);
    check(pthread_create(&timer_thread, NULL, timer_function, NULL) == 0);
}

void shutdown_system(void)
{
    pthread_mutex_lock(&job_queue_mutex);
    timer_running = 0;
    check(timer_delete(job_timer) == 0);
    check(pthread_kill(timer_thread, TIMER_SIGNAL) == 0);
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
    struct timespec no_wait = {0};
    int result;
    do {
        result = sigtimedwait(&timer_signals, NULL, &no_wait);
    } while (result >= 0 || errno == EINTR);
    check(errno == EAGAIN);
    check(pthread_sigmask(SIG_SETMASK, &old_mask, NULL) == 0);
}

