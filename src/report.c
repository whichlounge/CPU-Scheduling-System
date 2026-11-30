#include "shared_report.h"

#include <errno.h>
#include <fcntl.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

int main(int argc, char *argv[])
{
    int shm_fd;
    SharedReport *shared;
    sem_t *ready_sem;
    int i;
    int j;

    if (argc != 3) {
        fprintf(stderr, "Usage: %s <shared_memory_name> <semaphore_name>\n", argv[0]);
        return 1;
    }

    shm_fd = shm_open(argv[1], O_RDONLY, 0);
    if (shm_fd == -1) {
        perror("report: shm_open");
        return 1;
    }

    shared = (SharedReport *)mmap(NULL, sizeof(SharedReport), PROT_READ,
                                  MAP_SHARED, shm_fd, 0);
    if (shared == MAP_FAILED) {
        perror("report: mmap");
        close(shm_fd);
        return 1;
    }

    ready_sem = sem_open(argv[2], 0);
    if (ready_sem == SEM_FAILED) {
        perror("report: sem_open");
        munmap(shared, sizeof(SharedReport));
        close(shm_fd);
        return 1;
    }

    /* Block until the scheduler has copied the final metrics into shared memory. */
    while (sem_wait(ready_sem) == -1) {
        if (errno != EINTR) {
            perror("report: sem_wait");
            sem_close(ready_sem);
            munmap(shared, sizeof(SharedReport));
            close(shm_fd);
            return 1;
        }
    }

    printf("\n============================================================\n");
    printf("       FINAL REPORT (READ FROM POSIX SHARED MEMORY)\n");
    printf("============================================================\n");

    for (i = 0; i < shared->run_count; i++) {
        const ReportRun *run = &shared->runs[i];

        printf("\nAlgorithm: %s", run->algorithm);
        if (run->quantum > 0) {
            printf(" (quantum = %d)", run->quantum);
        }
        printf("\nContext switches: %d\n", run->context_switches);
        printf("%-12s %8s %8s %10s %10s %10s %10s\n",
               "Job", "Arrival", "Burst", "Completion", "Turnaround",
               "Waiting", "Response");

        for (j = 0; j < run->job_count; j++) {
            const ReportJob *job = &run->jobs[j];
            printf("%-12s %8d %8d %10d %10d %10d %10d\n",
                   job->id, job->arrival, job->burst, job->completion,
                   job->turnaround, job->waiting, job->response);
        }

        printf("Average turnaround: %.2f\n", run->avg_turnaround);
        printf("Average waiting:    %.2f\n", run->avg_waiting);
        printf("Average response:   %.2f\n", run->avg_response);
    }

    sem_close(ready_sem);
    munmap(shared, sizeof(SharedReport));
    close(shm_fd);
    return 0;
}
