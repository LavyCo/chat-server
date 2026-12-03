#ifndef DELTAQ_H
#define DELTAQ_H

#include <stdint.h>
#include <pthread.h>
#include <semaphore.h>

#define NUM_WORKERS 4
#define NS_PER_MS 1000000ULL

struct job {
    struct job *next;
    int id;
    uint64_t delta_ms;
    uint64_t due_ms;
    uint64_t due_ns; 
};

extern struct job *delta_queue, *job_queue, *ready_tail;
extern pthread_mutex_t job_queue_mutex;
extern sem_t job_queue_count;

void check(int ok);
uint64_t get_time_ms(void);
uint64_t get_time_ns(void);
void sleep_ms(unsigned int ms);
void initialize_job_queue(void);
void enqueue_job(int id, unsigned int delay_ms);
void advance_time_locked(uint64_t elapsed);
void start_system(void);
void shutdown_system(void);
void process_job(struct job *job);

#endif
