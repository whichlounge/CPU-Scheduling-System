#define _DEFAULT_SOURCE

#include "shared_report.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <unistd.h>

#ifndef UNIT_USEC
#define UNIT_USEC 100000  /* One simulated CPU time unit = 100 milliseconds. */
#endif

#define MAX_GANTT_SEGMENTS 20000
#define INPUT_LINE_SIZE 256

/* ---------- Data structures ---------- */

typedef struct {
    char id[JOB_ID_SIZE];
    int arrival;
    int burst;
    int priority;
} InputJob;

typedef struct {
    char id[JOB_ID_SIZE];
    int arrival;
    int burst;
    int priority;

    int remaining;
    int first_start;
    int completion;
    int started;
    int needs_resume_log;
    int in_ready_queue;

    int run_time;
    int thread_created;
    pthread_t thread;
    sem_t run_sem;
} Job;

typedef struct {
    char id[JOB_ID_SIZE];
    int start;
    int end;
} GanttSegment;

typedef struct {
    char id[JOB_ID_SIZE];
    int arrival;
    int burst;
    int completion;
    int turnaround;
    int waiting;
    int response;
} JobResult;

typedef struct {
    char algorithm[20];
    int quantum;
    int context_switches;
    int job_count;
    double avg_turnaround;
    double avg_waiting;
    double avg_response;
    JobResult jobs[MAX_JOBS];
} SimulationResult;

typedef enum {
    ALG_FCFS,
    ALG_SJF,
    ALG_SRTF,
    ALG_RR,
    ALG_PRIORITY
} Algorithm;

/* ---------- Shared scheduler state ---------- */

static InputJob input_jobs[MAX_JOBS];
static int input_job_count = 0;

static Job jobs[MAX_JOBS];
static int job_count = 0;
static int arrival_order[MAX_JOBS];

static int ready_queue[MAX_JOBS];
static int ready_count = 0;

static GanttSegment gantt[MAX_GANTT_SEGMENTS];
static int gantt_count = 0;

static int logical_time = 0;
static int next_arrival_position = 0;
static int arrival_sync_time = -1;
static int completed_count = 0;
static int context_switches = 0;
static int last_cpu_job = -1;
static int stop_workers = 0;

static int log_pipe_fd = -1;
static sem_t done_sem;

static pthread_mutex_t state_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t time_changed = PTHREAD_COND_INITIALIZER;
static pthread_cond_t arrivals_updated = PTHREAD_COND_INITIALIZER;

/* Implemented in logger.c. Called in the logger child process. */
void logger_process(int pipe_read_fd, int pipe_write_fd);

/* ---------- Small utility functions ---------- */

static void print_usage(const char *program)
{
    printf("Usage: %s <input_file> <algorithm> [quantum]\n", program);
    printf("  algorithm: fcfs | sjf | srtf | rr | all | priority\n");
    printf("  quantum:   positive integer for rr/all (default is 2)\n\n");
    printf("Examples:\n");
    printf("  %s inputs/jobs1.txt fcfs\n", program);
    printf("  %s inputs/jobs1.txt rr 2\n", program);
    printf("  %s inputs/jobs1.txt all 2\n", program);
    printf("  %s inputs/jobs2.txt priority\n", program);
}

static int parse_nonnegative_integer(const char *text, int *value)
{
    char *end_pointer;
    long parsed;

    errno = 0;
    parsed = strtol(text, &end_pointer, 10);
    if (text[0] == '\0' || *end_pointer != '\0' || errno == ERANGE ||
        parsed < 0 || parsed > INT_MAX) {
        return -1;
    }

    *value = (int)parsed;
    return 0;
}

static int read_input_file(const char *filename)
{
    FILE *file;
    char line[INPUT_LINE_SIZE];
    int line_number = 0;

    file = fopen(filename, "r");
    if (file == NULL) {
        perror("Cannot open input file");
        return -1;
    }

    input_job_count = 0;

    while (fgets(line, sizeof(line), file) != NULL) {
        char *comment;
        char *tokens[5];
        char *token;
        int token_count = 0;
        int arrival;
        int burst;
        int priority = 0;
        int i;

        line_number++;
        comment = strchr(line, '#');
        if (comment != NULL) {
            *comment = '\0';
        }

        token = strtok(line, " \t\r\n");
        while (token != NULL && token_count < 5) {
            tokens[token_count++] = token;
            token = strtok(NULL, " \t\r\n");
        }

        if (token_count == 0) {
            continue;
        }

        if (token_count < 3 || token_count > 4) {
            fprintf(stderr, "Input error on line %d: expected 3 fields, or 4 with priority.\n",
                    line_number);
            fclose(file);
            return -1;
        }

        if (strlen(tokens[0]) >= JOB_ID_SIZE) {
            fprintf(stderr, "Input error on line %d: job ID is too long (maximum %d characters).\n",
                    line_number, JOB_ID_SIZE - 1);
            fclose(file);
            return -1;
        }

        if (parse_nonnegative_integer(tokens[1], &arrival) != 0 ||
            parse_nonnegative_integer(tokens[2], &burst) != 0 ||
            (token_count == 4 && parse_nonnegative_integer(tokens[3], &priority) != 0)) {
            fprintf(stderr, "Input error on line %d: times and priority must be non-negative integers.\n",
                    line_number);
            fclose(file);
            return -1;
        }

        if (burst == 0) {
            fprintf(stderr, "Input error on line %d: burst time must be greater than zero.\n",
                    line_number);
            fclose(file);
            return -1;
        }

        if (input_job_count >= MAX_JOBS) {
            fprintf(stderr, "Input error: this version supports up to %d jobs.\n", MAX_JOBS);
            fclose(file);
            return -1;
        }

        for (i = 0; i < input_job_count; i++) {
            if (strcmp(input_jobs[i].id, tokens[0]) == 0) {
                fprintf(stderr, "Input error on line %d: duplicate job ID '%s'.\n",
                        line_number, tokens[0]);
                fclose(file);
                return -1;
            }
        }

        strcpy(input_jobs[input_job_count].id, tokens[0]);
        input_jobs[input_job_count].arrival = arrival;
        input_jobs[input_job_count].burst = burst;
        input_jobs[input_job_count].priority = priority;
        input_job_count++;
    }

    if (ferror(file)) {
        perror("Error while reading input file");
        fclose(file);
        return -1;
    }

    fclose(file);

    if (input_job_count == 0) {
        fprintf(stderr, "Input error: the input file contains no jobs.\n");
        return -1;
    }

    return 0;
}

static const char *algorithm_name(Algorithm algorithm)
{
    switch (algorithm) {
        case ALG_FCFS: return "FCFS";
        case ALG_SJF: return "SJF";
        case ALG_SRTF: return "SRTF";
        case ALG_RR: return "Round Robin";
        case ALG_PRIORITY: return "Priority";
        default: return "Unknown";
    }
}

static void log_event_locked(const char *format, ...)
{
    char message[300];
    int length;
    va_list arguments;

    if (log_pipe_fd == -1) {
        return;
    }

    va_start(arguments, format);
    length = vsnprintf(message, sizeof(message) - 2, format, arguments);
    va_end(arguments);

    if (length < 0) {
        return;
    }
    if (length > (int)sizeof(message) - 2) {
        length = (int)sizeof(message) - 2;
    }

    message[length++] = '\n';
    message[length] = '\0';

    /* Each event is sent with one small write, so pipe writes stay atomic. */
    if (write(log_pipe_fd, message, (size_t)length) == -1 && errno != EINTR) {
        /* Logging failure must not stop the scheduler. */
    }
}

static void wait_for_semaphore(sem_t *semaphore)
{
    while (sem_wait(semaphore) == -1) {
        if (errno != EINTR) {
            perror("sem_wait");
            exit(EXIT_FAILURE);
        }
    }
}

static int get_remaining(int index)
{
    int remaining;
    pthread_mutex_lock(&state_mutex);
    remaining = jobs[index].remaining;
    pthread_mutex_unlock(&state_mutex);
    return remaining;
}

static int get_completed_count(void)
{
    int value;
    pthread_mutex_lock(&state_mutex);
    value = completed_count;
    pthread_mutex_unlock(&state_mutex);
    return value;
}

/* ---------- Ready queue and arrival thread ---------- */

static void enqueue_ready_locked(int index)
{
    if (jobs[index].in_ready_queue || jobs[index].remaining <= 0) {
        return;
    }

    if (ready_count < MAX_JOBS) {
        ready_queue[ready_count++] = index;
        jobs[index].in_ready_queue = 1;
    }
}

static void remove_ready_position_locked(int position)
{
    int i;
    int removed_index = ready_queue[position];

    for (i = position; i < ready_count - 1; i++) {
        ready_queue[i] = ready_queue[i + 1];
    }
    ready_count--;
    jobs[removed_index].in_ready_queue = 0;
}

static int compare_arrival_order(int left, int right)
{
    if (jobs[left].arrival < jobs[right].arrival) return -1;
    if (jobs[left].arrival > jobs[right].arrival) return 1;
    return strcmp(jobs[left].id, jobs[right].id);
}

static void prepare_arrival_order(void)
{
    int i;
    int j;

    for (i = 0; i < job_count; i++) {
        arrival_order[i] = i;
    }

    /* Simple bubble sort is sufficient for the small fixed-size job table. */
    for (i = 0; i < job_count - 1; i++) {
        for (j = 0; j < job_count - i - 1; j++) {
            if (compare_arrival_order(arrival_order[j], arrival_order[j + 1]) > 0) {
                int temporary = arrival_order[j];
                arrival_order[j] = arrival_order[j + 1];
                arrival_order[j + 1] = temporary;
            }
        }
    }
}

static void *arrival_thread_main(void *unused)
{
    (void)unused;
    pthread_mutex_lock(&state_mutex);

    while (next_arrival_position < job_count) {
        while (next_arrival_position < job_count) {
            int index = arrival_order[next_arrival_position];
            if (jobs[index].arrival > logical_time) {
                break;
            }

            enqueue_ready_locked(index);
            log_event_locked("t=%d ARRIVED %s", logical_time, jobs[index].id);
            next_arrival_position++;
        }

        /* Tell the dispatcher that all arrivals up to this time are queued. */
        arrival_sync_time = logical_time;
        pthread_cond_broadcast(&arrivals_updated);

        if (next_arrival_position >= job_count) {
            break;
        }

        pthread_cond_wait(&time_changed, &state_mutex);
    }

    /* INT_MAX means that every job has already arrived. */
    arrival_sync_time = INT_MAX;
    pthread_cond_broadcast(&arrivals_updated);
    pthread_mutex_unlock(&state_mutex);
    return NULL;
}

static void wait_until_arrivals_are_processed(int time_value)
{
    pthread_mutex_lock(&state_mutex);
    while (arrival_sync_time < time_value) {
        pthread_cond_wait(&arrivals_updated, &state_mutex);
    }
    pthread_mutex_unlock(&state_mutex);
}

/* ---------- Job threads and Gantt chart ---------- */

static void *job_thread_main(void *argument)
{
    Job *job = (Job *)argument;

    for (;;) {
        int current_run_time;
        int remaining;

        wait_for_semaphore(&job->run_sem);

        pthread_mutex_lock(&state_mutex);
        if (stop_workers) {
            pthread_mutex_unlock(&state_mutex);
            break;
        }

        current_run_time = job->run_time;
        remaining = job->remaining;
        printf("[t=%2d] %-8s running (remaining %d)\n",
               current_run_time, job->id, remaining);
        pthread_mutex_unlock(&state_mutex);

        /* Sleep only simulates one unit of CPU work; it is not synchronization. */
        usleep(UNIT_USEC);
        if (sem_post(&done_sem) == -1) {
            perror("sem_post(done)");
            return NULL;
        }
    }

    return NULL;
}

static void add_gantt_segment_locked(const char *id, int start, int end)
{
    if (gantt_count > 0 && strcmp(gantt[gantt_count - 1].id, id) == 0 &&
        gantt[gantt_count - 1].end == start) {
        gantt[gantt_count - 1].end = end;
        return;
    }

    if (gantt_count >= MAX_GANTT_SEGMENTS) {
        fprintf(stderr, "Warning: Gantt chart reached its segment limit.\n");
        return;
    }

    strcpy(gantt[gantt_count].id, id);
    gantt[gantt_count].start = start;
    gantt[gantt_count].end = end;
    gantt_count++;
}

static void run_one_time_unit(int index)
{
    Job *job = &jobs[index];
    int next_time;

    pthread_mutex_lock(&state_mutex);

    if (last_cpu_job != -1 && last_cpu_job != index) {
        context_switches++;
        printf("[t=%2d] ---- context switch: %s -> %s ----\n",
               logical_time, jobs[last_cpu_job].id, job->id);
    }
    last_cpu_job = index;

    add_gantt_segment_locked(job->id, logical_time, logical_time + 1);
    job->run_time = logical_time;

    if (!job->started) {
        job->started = 1;
        job->first_start = logical_time;
        log_event_locked("t=%d STARTED %s", logical_time, job->id);
    } else if (job->needs_resume_log) {
        log_event_locked("t=%d RESUMED %s", logical_time, job->id);
        job->needs_resume_log = 0;
    }

    pthread_mutex_unlock(&state_mutex);

    /* Dispatcher grants exactly one time unit to this job thread. */
    if (sem_post(&job->run_sem) == -1) {
        perror("sem_post(job)");
        exit(EXIT_FAILURE);
    }
    wait_for_semaphore(&done_sem);

    pthread_mutex_lock(&state_mutex);
    job->remaining--;
    logical_time++;
    next_time = logical_time;

    if (job->remaining == 0) {
        job->completion = logical_time;
        completed_count++;
        log_event_locked("t=%d FINISHED %s", logical_time, job->id);
        printf("[t=%2d] %-8s finished\n", logical_time, job->id);
    }

    pthread_cond_broadcast(&time_changed);
    pthread_mutex_unlock(&state_mutex);

    /* Enforce arrival-before-requeue ordering at every time-unit boundary. */
    wait_until_arrivals_are_processed(next_time);
}

static void advance_idle_time(void)
{
    int next_time;

    pthread_mutex_lock(&state_mutex);
    printf("[t=%2d] CPU IDLE\n", logical_time);
    add_gantt_segment_locked("IDLE", logical_time, logical_time + 1);
    last_cpu_job = -1;
    logical_time++;
    next_time = logical_time;
    pthread_cond_broadcast(&time_changed);
    pthread_mutex_unlock(&state_mutex);

    wait_until_arrivals_are_processed(next_time);
}

/* ---------- Algorithm selection ---------- */

static int job_is_better(Algorithm algorithm, int candidate, int current)
{
    if (current == -1) {
        return 1;
    }

    if (algorithm == ALG_SJF) {
        if (jobs[candidate].burst != jobs[current].burst) {
            return jobs[candidate].burst < jobs[current].burst;
        }
    } else if (algorithm == ALG_SRTF) {
        if (jobs[candidate].remaining != jobs[current].remaining) {
            return jobs[candidate].remaining < jobs[current].remaining;
        }
    } else if (algorithm == ALG_PRIORITY) {
        if (jobs[candidate].priority != jobs[current].priority) {
            return jobs[candidate].priority < jobs[current].priority;
        }
    }

    if (jobs[candidate].arrival != jobs[current].arrival) {
        return jobs[candidate].arrival < jobs[current].arrival;
    }
    return strcmp(jobs[candidate].id, jobs[current].id) < 0;
}

static int take_next_ready_job(Algorithm algorithm)
{
    int position = 0;
    int i;
    int selected;

    pthread_mutex_lock(&state_mutex);

    if (ready_count == 0) {
        pthread_mutex_unlock(&state_mutex);
        return -1;
    }

    if (algorithm == ALG_SJF || algorithm == ALG_SRTF || algorithm == ALG_PRIORITY) {
        for (i = 1; i < ready_count; i++) {
            if (job_is_better(algorithm, ready_queue[i], ready_queue[position])) {
                position = i;
            }
        }
    }
    /* FCFS and RR both take the first entry in the FIFO ready queue. */

    selected = ready_queue[position];
    remove_ready_position_locked(position);
    pthread_mutex_unlock(&state_mutex);
    return selected;
}

static int get_shorter_ready_job_exists(int running_index)
{
    int i;
    int found = 0;

    pthread_mutex_lock(&state_mutex);
    for (i = 0; i < ready_count; i++) {
        int queued_index = ready_queue[i];
        /* Equal remaining times do not preempt the currently running job. */
        if (jobs[queued_index].remaining < jobs[running_index].remaining) {
            found = 1;
            break;
        }
    }
    pthread_mutex_unlock(&state_mutex);
    return found;
}

static void mark_preempted_and_requeue(int index, const char *reason)
{
    pthread_mutex_lock(&state_mutex);
    log_event_locked("t=%d PREEMPTED %s (%s)", logical_time, jobs[index].id, reason);
    jobs[index].needs_resume_log = 1;
    enqueue_ready_locked(index);
    pthread_mutex_unlock(&state_mutex);
}

/* ---------- Run one complete scheduling simulation ---------- */

static int run_simulation(Algorithm algorithm, int quantum, SimulationResult *result)
{
    pthread_t arrival_thread;
    int i;
    int workers_created = 0;
    int job_semaphores_initialized = 0;
    int arrival_created = 0;

    job_count = input_job_count;
    ready_count = 0;
    gantt_count = 0;
    logical_time = 0;
    next_arrival_position = 0;
    arrival_sync_time = -1;
    completed_count = 0;
    context_switches = 0;
    last_cpu_job = -1;
    stop_workers = 0;

    for (i = 0; i < job_count; i++) {
        memset(&jobs[i], 0, sizeof(Job));
        strcpy(jobs[i].id, input_jobs[i].id);
        jobs[i].arrival = input_jobs[i].arrival;
        jobs[i].burst = input_jobs[i].burst;
        jobs[i].priority = input_jobs[i].priority;
        jobs[i].remaining = input_jobs[i].burst;
        jobs[i].first_start = -1;
        jobs[i].completion = -1;
    }

    prepare_arrival_order();

    printf("\n============================================================\n");
    printf("Running %s", algorithm_name(algorithm));
    if (algorithm == ALG_RR) {
        printf(" (quantum = %d)", quantum);
    }
    printf("\n============================================================\n");

    pthread_mutex_lock(&state_mutex);
    log_event_locked("--- SIMULATION START: %s ---", algorithm_name(algorithm));
    pthread_mutex_unlock(&state_mutex);

    if (sem_init(&done_sem, 0, 0) == -1) {
        perror("sem_init(done)");
        return -1;
    }

    for (i = 0; i < job_count; i++) {
        if (sem_init(&jobs[i].run_sem, 0, 0) == -1) {
            perror("sem_init(job)");
            goto thread_creation_error;
        }
        job_semaphores_initialized++;
    }

    for (i = 0; i < job_count; i++) {
        if (pthread_create(&jobs[i].thread, NULL, job_thread_main, &jobs[i]) != 0) {
            fprintf(stderr, "Could not create job thread for %s.\n", jobs[i].id);
            goto thread_creation_error;
        }
        jobs[i].thread_created = 1;
        workers_created++;
    }

    if (pthread_create(&arrival_thread, NULL, arrival_thread_main, NULL) != 0) {
        fprintf(stderr, "Could not create arrival thread.\n");
        goto thread_creation_error;
    }
    arrival_created = 1;

    wait_until_arrivals_are_processed(0);

    while (get_completed_count() < job_count) {
        int index = take_next_ready_job(algorithm);

        if (index == -1) {
            advance_idle_time();
            continue;
        }

        if (algorithm == ALG_FCFS || algorithm == ALG_SJF || algorithm == ALG_PRIORITY) {
            /* Non-preemptive: keep the selected job until it has finished. */
            while (get_remaining(index) > 0) {
                run_one_time_unit(index);
            }
        } else if (algorithm == ALG_RR) {
            int used = 0;

            while (used < quantum && get_remaining(index) > 0) {
                run_one_time_unit(index);
                used++;
            }

            if (get_remaining(index) > 0) {
                /* Arrivals for this boundary were queued before this requeue. */
                mark_preempted_and_requeue(index, "quantum expired");
            }
        } else if (algorithm == ALG_SRTF) {
            int keep_running = 1;

            while (keep_running && get_remaining(index) > 0) {
                run_one_time_unit(index);

                if (get_remaining(index) == 0) {
                    break;
                }

                if (get_shorter_ready_job_exists(index)) {
                    mark_preempted_and_requeue(index, "shorter remaining time arrived");
                    keep_running = 0;
                }
                /* If remaining times are equal, the running job continues. */
            }
        }
    }

    if (arrival_created) {
        pthread_join(arrival_thread, NULL);
    }

    pthread_mutex_lock(&state_mutex);
    stop_workers = 1;
    pthread_mutex_unlock(&state_mutex);

    for (i = 0; i < job_count; i++) {
        sem_post(&jobs[i].run_sem);
    }
    for (i = 0; i < workers_created; i++) {
        pthread_join(jobs[i].thread, NULL);
    }

    for (i = 0; i < job_count; i++) {
        sem_destroy(&jobs[i].run_sem);
    }
    sem_destroy(&done_sem);

    pthread_mutex_lock(&state_mutex);
    log_event_locked("--- SIMULATION END: %s at t=%d ---", algorithm_name(algorithm), logical_time);
    pthread_mutex_unlock(&state_mutex);

    memset(result, 0, sizeof(*result));
    strcpy(result->algorithm, algorithm_name(algorithm));
    result->quantum = (algorithm == ALG_RR) ? quantum : 0;
    result->context_switches = context_switches;
    result->job_count = job_count;

    for (i = 0; i < job_count; i++) {
        int turnaround = jobs[i].completion - jobs[i].arrival;
        int waiting = turnaround - jobs[i].burst;
        int response = jobs[i].first_start - jobs[i].arrival;

        strcpy(result->jobs[i].id, jobs[i].id);
        result->jobs[i].arrival = jobs[i].arrival;
        result->jobs[i].burst = jobs[i].burst;
        result->jobs[i].completion = jobs[i].completion;
        result->jobs[i].turnaround = turnaround;
        result->jobs[i].waiting = waiting;
        result->jobs[i].response = response;

        result->avg_turnaround += turnaround;
        result->avg_waiting += waiting;
        result->avg_response += response;
    }

    result->avg_turnaround /= job_count;
    result->avg_waiting /= job_count;
    result->avg_response /= job_count;

    printf("\nGantt chart:\n");
    for (i = 0; i < gantt_count; i++) {
        printf("[%d-%d %s]", gantt[i].start, gantt[i].end, gantt[i].id);
        if (i + 1 < gantt_count) {
            printf("  ");
        }
    }
    printf("\n\n");

    printf("%-10s %8s %8s %10s %10s %10s %10s\n",
           "Job", "Arrival", "Burst", "Completion", "Turnaround", "Waiting", "Response");
    for (i = 0; i < job_count; i++) {
        printf("%-10s %8d %8d %10d %10d %10d %10d\n",
               result->jobs[i].id, result->jobs[i].arrival, result->jobs[i].burst,
               result->jobs[i].completion, result->jobs[i].turnaround,
               result->jobs[i].waiting, result->jobs[i].response);
    }
    printf("%-10s %34s %10.2f %10.2f %10.2f\n",
           "Average", "", result->avg_turnaround, result->avg_waiting,
           result->avg_response);
    printf("Context switches: %d\n", result->context_switches);

    return 0;

thread_creation_error:
    pthread_mutex_lock(&state_mutex);
    stop_workers = 1;
    pthread_mutex_unlock(&state_mutex);

    for (i = 0; i < workers_created; i++) {
        sem_post(&jobs[i].run_sem);
    }
    for (i = 0; i < workers_created; i++) {
        pthread_join(jobs[i].thread, NULL);
    }
    if (arrival_created) {
        pthread_join(arrival_thread, NULL);
    }
    for (i = 0; i < job_semaphores_initialized; i++) {
        sem_destroy(&jobs[i].run_sem);
    }
    sem_destroy(&done_sem);
    return -1;
}

/* ---------- Comparison and results.txt ---------- */

static void print_comparison_table(const SimulationResult results[], int count)
{
    int i;

    printf("\n================ ALGORITHM COMPARISON ================\n");
    printf("%-18s %14s %16s %14s %18s\n",
           "Algorithm", "Avg waiting", "Avg turnaround", "Avg response", "Context switches");

    for (i = 0; i < count; i++) {
        char label[32];
        strcpy(label, results[i].algorithm);
        if (results[i].quantum > 0) {
            snprintf(label, sizeof(label), "RR (q=%d)", results[i].quantum);
        }
        printf("%-18s %14.2f %16.2f %14.2f %18d\n",
               label, results[i].avg_waiting, results[i].avg_turnaround,
               results[i].avg_response, results[i].context_switches);
    }
}

static int append_comparison_to_file(const char *input_filename,
                                     const SimulationResult results[], int count)
{
    FILE *file = fopen("results.txt", "a");
    int i;

    if (file == NULL) {
        perror("Cannot open results.txt");
        return -1;
    }

    fprintf(file, "\nInput file: %s\n", input_filename);
    fprintf(file, "%-18s %14s %16s %14s %18s\n",
            "Algorithm", "Avg waiting", "Avg turnaround", "Avg response", "Context switches");

    for (i = 0; i < count; i++) {
        char label[32];
        strcpy(label, results[i].algorithm);
        if (results[i].quantum > 0) {
            snprintf(label, sizeof(label), "RR (q=%d)", results[i].quantum);
        }
        fprintf(file, "%-18s %14.2f %16.2f %14.2f %18d\n",
                label, results[i].avg_waiting, results[i].avg_turnaround,
                results[i].avg_response, results[i].context_switches);
    }

    fclose(file);
    return 0;
}

/* ---------- Shared-memory report process ---------- */

static void copy_results_to_shared(SharedReport *shared,
                                   const SimulationResult results[], int count)
{
    int i;
    int j;

    memset(shared, 0, sizeof(*shared));
    shared->run_count = count;

    for (i = 0; i < count; i++) {
        ReportRun *destination = &shared->runs[i];
        strcpy(destination->algorithm, results[i].algorithm);
        destination->quantum = results[i].quantum;
        destination->context_switches = results[i].context_switches;
        destination->job_count = results[i].job_count;
        destination->avg_turnaround = results[i].avg_turnaround;
        destination->avg_waiting = results[i].avg_waiting;
        destination->avg_response = results[i].avg_response;

        for (j = 0; j < results[i].job_count; j++) {
            strcpy(destination->jobs[j].id, results[i].jobs[j].id);
            destination->jobs[j].arrival = results[i].jobs[j].arrival;
            destination->jobs[j].burst = results[i].jobs[j].burst;
            destination->jobs[j].completion = results[i].jobs[j].completion;
            destination->jobs[j].turnaround = results[i].jobs[j].turnaround;
            destination->jobs[j].waiting = results[i].jobs[j].waiting;
            destination->jobs[j].response = results[i].jobs[j].response;
        }
    }
}

static int launch_shared_memory_report(const SimulationResult results[], int count)
{
    char shm_name[64];
    char semaphore_name[64];
    int shm_fd;
    SharedReport *shared;
    sem_t *ready_sem;
    pid_t child;
    int status;

    snprintf(shm_name, sizeof(shm_name), "/mini_scheduler_shm_%ld", (long)getpid());
    snprintf(semaphore_name, sizeof(semaphore_name), "/mini_scheduler_sem_%ld", (long)getpid());

    shm_fd = shm_open(shm_name, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (shm_fd == -1) {
        perror("shm_open");
        return -1;
    }

    if (ftruncate(shm_fd, (off_t)sizeof(SharedReport)) == -1) {
        perror("ftruncate");
        close(shm_fd);
        shm_unlink(shm_name);
        return -1;
    }

    shared = (SharedReport *)mmap(NULL, sizeof(SharedReport), PROT_READ | PROT_WRITE,
                                  MAP_SHARED, shm_fd, 0);
    if (shared == MAP_FAILED) {
        perror("mmap shared report");
        close(shm_fd);
        shm_unlink(shm_name);
        return -1;
    }

    ready_sem = sem_open(semaphore_name, O_CREAT | O_EXCL, 0600, 0);
    if (ready_sem == SEM_FAILED) {
        perror("sem_open report semaphore");
        munmap(shared, sizeof(SharedReport));
        close(shm_fd);
        shm_unlink(shm_name);
        return -1;
    }

    fflush(stdout);
    child = fork();
    if (child == -1) {
        perror("fork report");
        sem_close(ready_sem);
        sem_unlink(semaphore_name);
        munmap(shared, sizeof(SharedReport));
        close(shm_fd);
        shm_unlink(shm_name);
        return -1;
    }

    if (child == 0) {
        /* Do not let the report child keep the logger pipe open across exec. */
        if (log_pipe_fd != -1) {
            close(log_pipe_fd);
        }
        sem_close(ready_sem);
        munmap(shared, sizeof(SharedReport));
        close(shm_fd);
        execl("./report", "report", shm_name, semaphore_name, (char *)NULL);
        perror("exec report");
        _exit(127);
    }

    /* The report child waits on ready_sem until this copy is complete. */
    copy_results_to_shared(shared, results, count);
    if (sem_post(ready_sem) == -1) {
        perror("sem_post(report ready)");
    }

    while (waitpid(child, &status, 0) == -1) {
        if (errno != EINTR) {
            perror("waitpid(report)");
            status = -1;
            break;
        }
    }

    sem_close(ready_sem);
    sem_unlink(semaphore_name);
    munmap(shared, sizeof(SharedReport));
    close(shm_fd);
    shm_unlink(shm_name);

    return (status == -1 || !WIFEXITED(status) || WEXITSTATUS(status) != 0) ? -1 : 0;
}

/* ---------- Logger process setup and cleanup ---------- */

static int start_logger_process(pid_t *logger_pid)
{
    int pipe_fds[2];
    pid_t child;

    if (pipe(pipe_fds) == -1) {
        perror("pipe");
        return -1;
    }

    child = fork();
    if (child == -1) {
        perror("fork logger");
        close(pipe_fds[0]);
        close(pipe_fds[1]);
        return -1;
    }

    if (child == 0) {
        logger_process(pipe_fds[0], pipe_fds[1]);
        _exit(1);
    }

    close(pipe_fds[0]);
    log_pipe_fd = pipe_fds[1];
    *logger_pid = child;
    return 0;
}

static void stop_logger_process(pid_t logger_pid)
{
    int status;

    if (log_pipe_fd != -1) {
        close(log_pipe_fd);
        log_pipe_fd = -1;
    }

    while (waitpid(logger_pid, &status, 0) == -1) {
        if (errno != EINTR) {
            perror("waitpid(logger)");
            break;
        }
    }
}

/* ---------- Main ---------- */

int main(int argc, char *argv[])
{
    Algorithm selected_algorithm;
    Algorithm algorithms[5] = {ALG_FCFS, ALG_SJF, ALG_SRTF, ALG_RR, ALG_PRIORITY};
    SimulationResult results[MAX_REPORT_RUNS];
    int result_count = 0;
    int quantum = 2;
    int i;
    int run_all = 0;
    pid_t logger_pid;

    signal(SIGPIPE, SIG_IGN);

    if (argc < 3 || argc > 4) {
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    if (argc == 4) {
        if (parse_nonnegative_integer(argv[3], &quantum) != 0 || quantum == 0) {
            fprintf(stderr, "Quantum must be a positive integer.\n");
            return EXIT_FAILURE;
        }
    }

    if (strcmp(argv[2], "fcfs") == 0) {
        selected_algorithm = ALG_FCFS;
    } else if (strcmp(argv[2], "sjf") == 0) {
        selected_algorithm = ALG_SJF;
    } else if (strcmp(argv[2], "srtf") == 0) {
        selected_algorithm = ALG_SRTF;
    } else if (strcmp(argv[2], "rr") == 0) {
        selected_algorithm = ALG_RR;
    } else if (strcmp(argv[2], "priority") == 0) {
        selected_algorithm = ALG_PRIORITY;
    } else if (strcmp(argv[2], "all") == 0) {
        run_all = 1;
        selected_algorithm = ALG_FCFS;
    } else {
        fprintf(stderr, "Unknown algorithm '%s'.\n", argv[2]);
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    if (argc == 4 && selected_algorithm != ALG_RR && !run_all) {
        fprintf(stderr, "A quantum is accepted only with rr or all.\n");
        return EXIT_FAILURE;
    }
    if ((selected_algorithm == ALG_RR || run_all) && argc == 3) {
        printf("Quantum not supplied; using default quantum = 2.\n");
    }

    if (read_input_file(argv[1]) != 0) {
        return EXIT_FAILURE;
    }

    printf("Loaded %d job(s) from %s.\n", input_job_count, argv[1]);
    printf("One simulated time unit = %d microseconds.\n", UNIT_USEC);

    if (start_logger_process(&logger_pid) != 0) {
        return EXIT_FAILURE;
    }

    if (run_all) {
        for (i = 0; i < 5; i++) {
            if (run_simulation(algorithms[i], quantum, &results[result_count]) != 0) {
                stop_logger_process(logger_pid);
                return EXIT_FAILURE;
            }
            result_count++;
        }

        print_comparison_table(results, result_count);
        if (append_comparison_to_file(argv[1], results, result_count) != 0) {
            stop_logger_process(logger_pid);
            return EXIT_FAILURE;
        }
    } else {
        if (run_simulation(selected_algorithm, quantum, &results[0]) != 0) {
            stop_logger_process(logger_pid);
            return EXIT_FAILURE;
        }
        result_count = 1;
    }

    if (launch_shared_memory_report(results, result_count) != 0) {
        fprintf(stderr, "Warning: shared-memory report did not complete successfully.\n");
    }

    stop_logger_process(logger_pid);
    printf("\nLogger events were appended to schedule.log.\n");
    if (run_all) {
        printf("Comparison results were appended to results.txt.\n");
    }

    return EXIT_SUCCESS;
}
