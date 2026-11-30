#ifndef SHARED_REPORT_H
#define SHARED_REPORT_H

#define MAX_JOBS 100
#define MAX_REPORT_RUNS 5
#define JOB_ID_SIZE 32

/* This structure is shared by scheduler.c and report.c through POSIX shared memory. */
typedef struct {
    char id[JOB_ID_SIZE];
    int arrival;
    int burst;
    int completion;
    int turnaround;
    int waiting;
    int response;
} ReportJob;

typedef struct {
    char algorithm[20];
    int quantum;
    int context_switches;
    int job_count;
    double avg_turnaround;
    double avg_waiting;
    double avg_response;
    ReportJob jobs[MAX_JOBS];
} ReportRun;

typedef struct {
    int run_count;
    ReportRun runs[MAX_REPORT_RUNS];
} SharedReport;

#endif
