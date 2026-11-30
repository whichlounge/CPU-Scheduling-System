MINI CPU SCHEDULER - OPERATING SYSTEMS LAB PROJECT
=================================================

1. PROJECT CONTENTS
-------------------

Project folder:

  Mini_CPU_Scheduler_Project/
    src/
      scheduler.c       Main scheduler, input parser, scheduling algorithms,
                        job threads, arrival thread, dispatcher and IPC setup.
      logger.c          Logger child-process routine. It uses dup2() to make
                        the pipe read end standard input and appends events to
                        schedule.log.
      report.c          Separate report executable. It attaches to POSIX shared
                        memory, waits on a named semaphore and prints metrics.
      shared_report.h   Shared structure definition used by scheduler.c and
                        report.c. Both programs must use the same definition.
    inputs/
      jobs1.txt         Project brief example; used to verify Round Robin q=2.
      jobs2.txt         All jobs arrive at time 0.
      jobs3.txt         Contains idle gaps and gives different algorithm results.
      jobs4.txt         Ten jobs with unsorted arrival times; checks the 10-job
                        requirement and input sorting.
    Makefile            Builds scheduler and report with one make command.
    README.txt          This file: build, run, synchronization and assumptions.
    results.txt         Comparison tables produced by all mode for each input.
    schedule.log        Runtime event log created/appended by the logger process.

2. COMPILATION
--------------

Open a terminal and change to the project directory:

  cd Mini_CPU_Scheduler_Project

Build both programs with one command:

  make

The Makefile uses gcc, -Wall, -Wextra, -std=c11 and -pthread. POSIX shared
memory support is linked with -lrt. The build produces:

  scheduler    Main CPU scheduler executable
  report       Separate shared-memory report executable

To remove generated executables and runtime output files:

  make clean

Then rebuild with:

  make

3. RUN COMMANDS
---------------

General command format:

  ./scheduler <input_file> <algorithm> [quantum]

Algorithms:

  fcfs       First Come First Served (non-preemptive)
  sjf        Shortest Job First (non-preemptive)
  srtf       Shortest Remaining Time First (preemptive)
  rr         Round Robin (preemptive; quantum is optional and defaults to 2)
  all        Runs FCFS, SJF, SRTF, Round Robin and the bonus Priority scheduler
  priority   Bonus: non-preemptive priority scheduling

Examples:

  ./scheduler inputs/jobs1.txt fcfs
  ./scheduler inputs/jobs1.txt sjf
  ./scheduler inputs/jobs1.txt srtf
  ./scheduler inputs/jobs1.txt rr 2
  ./scheduler inputs/jobs2.txt priority
  ./scheduler inputs/jobs1.txt all 2

Run all-mode tests for the supplied inputs and regenerate results.txt:

  rm -f results.txt
  ./scheduler inputs/jobs1.txt all 2
  ./scheduler inputs/jobs2.txt all 2
  ./scheduler inputs/jobs3.txt all 2
  ./scheduler inputs/jobs4.txt all 2

The all command prints each algorithm's Gantt chart and per-job metrics, then
prints a comparison table. It also appends the comparison table for that input
to results.txt. Remove results.txt first when you want a clean report.

The logger appends events to schedule.log. The report program is started with
fork() + exec(); therefore, run ./scheduler from this project directory so
that ./report can be found.

4. INPUT FILE FORMAT
--------------------

Each non-comment line contains:

  job_id  arrival_time  burst_time  [priority]

The priority field is optional and is used only by the bonus Priority
scheduler. If it is omitted, priority is set to 0.

Examples:

  # ID  arrival  burst  priority
  P1 0 5 2
  P2 1 3 1
  P3 2 8 3

Lines beginning with # are comments. Inline comments are also accepted.
Jobs do not need to be sorted by arrival time. The parser checks for a missing
file, an empty file, malformed fields, negative values, zero burst times,
duplicate IDs and more than 100 jobs. Job IDs may contain up to 31 characters.

For the bonus Priority algorithm, a smaller numeric priority means a higher
priority. For example, priority 1 runs before priority 3. Priority scheduling
is non-preemptive. Equal priorities are resolved by earlier arrival time and
then lexicographically smaller job ID.

5. IMPLEMENTED SCHEDULING RULES
-------------------------------

FCFS:
  Select the earliest arrived ready job and run it until completion.

SJF:
  Whenever the CPU becomes free, select the ready job with the smallest
  original burst time. This implementation is non-preemptive.

SRTF:
  At every time-unit boundary, compare the running job's remaining time with
  ready jobs. Preempt only when a ready job has a strictly smaller remaining
  time. If the values are equal, the running job continues.

Round Robin:
  Run a job for at most the requested quantum, then put it at the back of the
  FIFO ready queue. Arrivals at the quantum-expiry boundary are enqueued before
  the preempted job is requeued.

Tie handling:
  Equal algorithm values are resolved by earlier arrival time, then
  lexicographically smaller job ID. FCFS and RR use FIFO order; simultaneous
  arrivals are sorted using the same arrival/ID rule.

Idle CPU:
  If no job is ready but jobs are still expected to arrive, the CPU is marked
  IDLE in the Gantt chart and logical time advances until the next arrival.

Context switches:
  A switch is counted only when the CPU changes directly from one job to a
  different job. Initial dispatch and transitions to/from IDLE are not counted.

Metrics:
  Turnaround = Completion - Arrival
  Waiting    = Turnaround - Burst
  Response   = First CPU allocation - Arrival

6. THREADS AND SYNCHRONIZATION
------------------------------

Job threads:
  There is one POSIX thread for every job. Each job thread blocks on its own
  run semaphore until the dispatcher posts it. It performs exactly one
  simulated time unit, prints its running line, sleeps briefly to simulate
  CPU work, and posts the shared done semaphore.

Arrival thread:
  A separate POSIX thread releases jobs at their arrival times. The dispatcher
  advances the logical clock and signals the arrival thread. Condition
  variables make the dispatcher wait until arrivals for the current boundary
  have been added. This ensures the Round Robin arrival-before-requeue rule.

Dispatcher:
  It selects jobs according to the requested algorithm, posts the selected
  job's run semaphore, and waits on the done semaphore before updating time,
  remaining burst, completion data and the Gantt chart.

Mutex:
  state_mutex protects the ready queue, job state shared by threads, logical
  time, arrival synchronization state, Gantt segments, context-switch and
  completion counters, and the worker shutdown flag. Console messages and
  logger event writes associated with these shared state changes are also
  issued while this mutex is held.

Semaphores and initial values:
  Each job's run semaphore: initial value 0; dispatcher posts it to grant CPU.
  done_sem:                initial value 0; job thread posts after one unit and
                           dispatcher waits before updating the simulation.
  report-ready semaphore:  named POSIX semaphore, initial value 0; scheduler
                           posts after writing shared memory and report waits.

Condition variables:
  time_changed wakes the arrival thread when logical time advances.
  arrivals_updated wakes the dispatcher once arrivals up to that time have
  been processed. They are used with state_mutex; there is no busy waiting.

7. PROCESS COMMUNICATION AND SHARED MEMORY
------------------------------------------

Logger process:
  The scheduler creates a pipe and forks the logger child before creating
  threads. The child closes the unused pipe write end and calls dup2() so the
  pipe read end becomes STDIN_FILENO. It reads standard input and appends event
  text to schedule.log. The parent sends short event lines through the pipe,
  closes its pipe write end when finished and waits for the logger child.

  Logged event types: ARRIVED, STARTED, RESUMED, PREEMPTED and FINISHED.

Final report process:
  POSIX shared memory is used (shm_open(), ftruncate() and mmap()). After all
  selected simulations finish, the scheduler forks a child and execs ./report.
  The report executable opens and maps the shared segment, then waits on the
  named report-ready semaphore. The scheduler copies all final per-job metrics
  and averages into the segment and posts the semaphore. The report then prints
  the data. The scheduler waits for the report child and removes the shared
  memory object and named semaphore.

8. BONUS IMPLEMENTED
--------------------

The selected optional bonus is NON-PREEMPTIVE PRIORITY SCHEDULING.

It is available with:

  ./scheduler inputs/jobs2.txt priority

It is also included as an extra row in all mode. The priority column is the
optional fourth field in the input file. Lower numeric values mean higher
priority. Ties use earlier arrival time, then job ID.


9. ASSUMPTIONS AND LIMITATIONS
-----------------------------

- The code is written in C using fixed-size arrays and POSIX APIs.
- Maximum supported jobs: 100. Job IDs: 31 characters maximum.
- One simulated CPU time unit is 100,000 microseconds (100 ms), set by the
  UNIT_USEC constant near the top of src/scheduler.c. It can be changed and
  rebuilt if a faster or slower demonstration is needed.
- Arrival, burst and priority values are non-negative integers; burst must be
  greater than zero. Priority is ignored by the four required algorithms.
- Job-ID tie breaking is lexicographical because IDs are strings.
- results.txt and schedule.log are appended to during normal runs. Delete them
  before running the commands in Section 3 if clean output files are required.
- The report executable is expected at ./report relative to the current
  working directory.
- Gantt storage is fixed at 20,000 segments. This is well above the supplied
  test cases but is a fixed implementation limit.

10. GROUP MEMBERS AND CONTRIBUTIONS - FILL THIS BEFORE SUBMISSION
------------------------------------------------------------------

Group member 1:
  Name: Laiba Yousaf
  Roll number: 23I-2135
  Contribution: Logger process (fork, pipe, dup2), shared-memory report (fork, exec), priority scheduling bonus, Makefile, integration and final testing

Group member 2:
  Name: Minhal Hassan
  Roll number: 24I-6109
  Contribution: Dispatcher, job threads, semaphore synchronization, mutex protection, SRTF and Round Robin algorithms, Gantt chart and scheduling metrics

Group member 3 (if applicable):
  Name: Zuha Aman
  Roll number: 24I-2103
  Contribution: Logger process (fork, pipe, dup2), shared-memory report (fork, exec), priority scheduling bonus, Makefile, integration and final testing


