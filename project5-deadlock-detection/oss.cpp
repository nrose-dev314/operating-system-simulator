// oss.cpp
// Author: Nathan Rose
// Date: November 3, 2026

#include <cstdio>
#include <cstdlib>
#include <unistd.h>
#include <ctime>
#include <csignal>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/wait.h>
#include <sys/msg.h>
#include <cstring>
#include <cstdarg>
#include <string>
#include <deque>
#include "resources.h"

#define CLOCK_KEY_PATH "./oss.cpp"
#define CLOCK_KEY_ID   1
#define NANO_IN_SEC 1000000000
#define CLOCK_STEP_NANO 10000000  // 10ms, added before and after messaging a worker
#define MAX_PROC 18  // most workers in the system at once
#define REAL_TIME_LIMIT 5  // stop launching new workers after more than 5 real seconds
#define MAX_LOG_LINES 10000  // stop writing to the log after this many lines
#define VERBOSE 1  // 1 = log every request, grant, release, and wait; 0 = leave those out
#define PERMS 0644  // permissions for the message queue

int clock_sharedID = -1;  // shared memory segment ID for the clock
int *sys_clock = nullptr;  // pointer to shared clock: sys_clock[0] = seconds, sys_clock[1] = nanoseconds

// message sent between oss and workers
typedef struct msgbuffer {
    long mtype;
    char strData[100];
    int intData;
} msgbuffer;

int msqid = -1;  // message queue ID; global so cleanup can remove it

// one entry per possible worker slot; the entry number is the process number (P0, P1, ...)
struct PCB {
    int occupied;
    pid_t pid;
    int start_seconds;
    int start_nano;
    int blocked;   // 1 if waiting on a resource
    int resources_held[NUM_RESOURCES];   // instances of each resource it has
    int requested_resource;   // resource it is waiting on, if blocked
};
PCB process_table[MAX_PROC];

// defaults match the example run in the spec's README section
int n_arg = 3;   // -n, total number of workers to launch
int s_arg = 2;   // -s, max number of workers running simultaneously
double t_arg = 4.0;   // -t, upper bound of each worker's run time (random from 1 to -t seconds)
double i_arg = 0.6;   // -i, minimum interval between launching workers
const char *log_name = "log.txt";   // -f, log file for oss output
FILE *log_file = nullptr;   // open log file
int log_lines = 0;   // lines written to the log so far

int total_launched = 0;   // how many workers have been launched so far
int num_running = 0;   // how many workers are currently running
int available[NUM_RESOURCES];   // resource table: instances of each resource still free
std::deque<int> blocked_queue;   // table entries of workers waiting on a resource, in the order they blocked
time_t start_time;   // real time oss started, for the 5-second launch limit

int total_requests = 0;   // resource requests from all workers
int granted_immediately = 0;   // requests granted as soon as they were made
int total_granted = 0;   // all grants, including after waiting; every 20 the allocation table prints
int deadlock_checks = 0;   // times deadlock detection has run
int workers_killed = 0;   // workers terminated by oss to break a deadlock

int last_launch_seconds = -100000;   // clock value at the last launch; starts far in the past so the first launch isn't blocked
int last_launch_nano = 0;

int last_print_seconds = 0;   // clock value at the last process table print
int last_print_nano = 0;

int last_check_seconds = 0;   // clock value at the last deadlock check
int last_check_nano = 0;

int last_slot_messaged = -1;   // table entry oss last sent a message to; used to pick the next one in turn

// prints oss output to both the screen and the log file, same format as printf;
// each call is one line, and the log stops after MAX_LOG_LINES
void oss_print(const char *format, ...) {
    va_list args;
    va_start(args, format);
    vprintf(format, args);
    va_end(args);

    if (log_file != nullptr && log_lines < MAX_LOG_LINES) {
        va_start(args, format);
        vfprintf(log_file, format, args);
        va_end(args);
        fflush(log_file);
        log_lines++;
    }
}

/*  kills any still-running workers, removes shared memory and the message queue,
    and closes the log; used by the signal handler and the error checks */
void cleanup_and_exit(int exit_code) {
    for (int idx = 0; idx < MAX_PROC; idx++) {
        if (process_table[idx].occupied) {
            kill(process_table[idx].pid, SIGKILL);
        }
    }

    if (sys_clock != nullptr) {
        shmdt(sys_clock);
    }
    if (clock_sharedID != -1) {
        shmctl(clock_sharedID, IPC_RMID, nullptr);
    }
    if (msqid != -1) {
        msgctl(msqid, IPC_RMID, nullptr);
    }
    if (log_file != nullptr) {
        fclose(log_file);
    }

    exit(exit_code);
}

// handles SIGINT (ctrl-c)
void signal_handler(int sig) {
    fprintf(stderr, "\nOSS: caught signal %d, terminating all workers and cleaning up\n", sig);
    if (log_file != nullptr && log_lines < MAX_LOG_LINES) {
        fprintf(log_file, "OSS: caught signal %d, terminating all workers and cleaning up\n", sig);
        log_lines++;
    }
    cleanup_and_exit(1);
}

void setup_signal_handlers() {
    signal(SIGINT, signal_handler);
}

/* true while oss can still launch workers: fewer than n_arg launched and no more
   than 5 real seconds passed (time() counts whole seconds) */
bool launches_allowed() {
    return total_launched < n_arg && time(nullptr) - start_time <= REAL_TIME_LIMIT;
}

void print_usage(const char *prog) {
    printf("Usage: %s [-h] [-n proc] [-s simul] [-t timelimitForChildren]\n", prog);
    printf("          [-i fractionOfSecondToLaunchChildren] [-f logfile]\n");
    printf("  -n  total workers to launch (default 3)\n");
    printf("  -s  max workers running at once, 1 to %d (default 2)\n", MAX_PROC);
    printf("  -t  each worker runs a random 1 to t seconds, at least 1 (default 4)\n");
    printf("  -i  min simulated seconds between launches (default 0.6)\n");
    printf("  -f  log file for oss output (default log.txt)\n");
}

// true if text is a whole number; stores it in result
bool parse_int(const char *text, int *result) {
    char *end;
    long value = strtol(text, &end, 10);
    if (end == text || *end != '\0') {
        return false;
    }
    *result = (int)value;
    return true;
}

// true if text is a decimal number; stores it in result
bool parse_double(const char *text, double *result) {
    char *end;
    double value = strtod(text, &end);
    if (end == text || *end != '\0') {
        return false;
    }
    *result = value;
    return true;
}

void parse_args(int argc, char **argv) {
    int opt;  // current option character returned by getopt
    while ((opt = getopt(argc, argv, "hn:s:t:i:f:")) != -1) {
        switch (opt) {
            case 'h':
                print_usage(argv[0]);
                exit(0);
            case 'n':
                if (!parse_int(optarg, &n_arg) || n_arg < 1) {
                    fprintf(stderr, "OSS: -n must be a whole number of at least 1\n");
                    exit(1);
                }
                break;
            case 's':
                if (!parse_int(optarg, &s_arg) || s_arg < 1 || s_arg > MAX_PROC) {
                    fprintf(stderr, "OSS: -s must be a whole number from 1 to %d\n", MAX_PROC);
                    exit(1);
                }
                break;
            case 't':
                if (!parse_double(optarg, &t_arg) || t_arg < 1.0) {
                    fprintf(stderr, "OSS: -t must be a number of at least 1\n");
                    exit(1);
                }
                break;
            case 'i':
                if (!parse_double(optarg, &i_arg) || i_arg < 0.0) {
                    fprintf(stderr, "OSS: -i must be a number of at least 0\n");
                    exit(1);
                }
                break;
            case 'f':
                log_name = optarg;
                break;
            default:
                print_usage(argv[0]);
                exit(1);
        }
    }
}

void setup_shared_memory() {
    key_t shm_key = ftok(CLOCK_KEY_PATH, CLOCK_KEY_ID);  // key used to identify the shared memory segment
    if (shm_key == -1) {
        perror("OSS: ftok failed");
        cleanup_and_exit(1);
    }

    clock_sharedID = shmget(shm_key, sizeof(int) * 2, IPC_CREAT | 0700);
    if (clock_sharedID == -1) {
        perror("OSS: shmget failed");
        cleanup_and_exit(1);
    }

    sys_clock = (int *)shmat(clock_sharedID, nullptr, 0);
    if (sys_clock == (void *)-1) {
        sys_clock = nullptr;   // so cleanup doesn't try to detach it
        perror("OSS: shmat failed");
        cleanup_and_exit(1);
    }

    sys_clock[0] = 0;
    sys_clock[1] = 0;
}

// creates the message queue that oss and the workers share
void setup_message_queue() {
    system("touch msgq.txt");

    // get a key for our message queue
    key_t key = ftok("msgq.txt", 1);
    if (key == -1) {
        perror("OSS: ftok for message queue failed");
        cleanup_and_exit(1);
    }

    // create our message queue
    msqid = msgget(key, PERMS | IPC_CREAT);
    if (msqid == -1) {
        perror("OSS: msgget failed");
        cleanup_and_exit(1);
    }
}

// advances the simulated clock by 10ms
void increment_clock() {
    sys_clock[1] += CLOCK_STEP_NANO;
    if (sys_clock[1] >= NANO_IN_SEC) {
        sys_clock[1] -= NANO_IN_SEC;
        sys_clock[0] += 1;
    }
}

// returns the index of an empty process table slot, or -1 if none free
int find_free_slot() {
    for (int idx = 0; idx < MAX_PROC; idx++) {
        if (!process_table[idx].occupied) {
            return idx;
        }
    }
    return -1;
}

// true once at least i_arg simulated seconds have passed since the last launch
bool interval_elapsed() {
    double elapsed = (sys_clock[0] - last_launch_seconds) +
                      (sys_clock[1] - last_launch_nano) / (double)NANO_IN_SEC;
    return elapsed >= i_arg;
}

// prints how many instances of each resource are still free
void print_available() {
    oss_print("Total resources available:\n");
    oss_print("    R0 R1 R2 R3 R4\n");
    oss_print("    %-2d %-2d %-2d %-2d %d\n", available[0], available[1], available[2], available[3], available[4]);
}

// prints what each worker in the system holds
void print_allocated() {
    oss_print("Resources allocated:\n");
    oss_print("    R0 R1 R2 R3 R4\n");
    for (int idx = 0; idx < MAX_PROC; idx++) {
        if (process_table[idx].occupied) {
            int *held = process_table[idx].resources_held;
            oss_print("P%-3d%-2d %-2d %-2d %-2d %d\n", idx, held[0], held[1], held[2], held[3], held[4]);
        }
    }
}

// prints each blocked worker and the resource it is waiting on
void print_blocked() {
    oss_print("Processes blocked:\n");
    int count = 0;
    for (int idx = 0; idx < MAX_PROC; idx++) {
        if (process_table[idx].occupied && process_table[idx].blocked) {
            oss_print("    P%d: Waiting on R%d\n", idx, process_table[idx].requested_resource);
            count++;
        }
    }
    if (count == 0) {
        oss_print("    none\n");
    }
}

// prints the process table, then the resource tables and the blocked list
void print_process_table() {
    oss_print("OSS PID:%d SysClockS: %d SysclockNano: %d\n", getpid(), sys_clock[0], sys_clock[1]);
    oss_print("Process Table:\n");
    oss_print("%-6s %-8s %-7s %-6s %-10s %s\n", "Entry", "Occupied", "PID", "StartS", "StartN", "Blocked");
    for (int idx = 0; idx < MAX_PROC; idx++) {
        oss_print("%-6d %-8d %-7d %-6d %-10d %d\n", idx, process_table[idx].occupied,
                  process_table[idx].pid, process_table[idx].start_seconds, process_table[idx].start_nano,
                  process_table[idx].blocked);
    }
    print_available();
    print_allocated();
    print_blocked();
}

// forks and execs a worker with a randomized time-to-live, filling its process table slot
void launch_worker(int slot) {
    // picks a random time from 1 second up to -t seconds, with random nanoseconds
    int max_seconds = (int)t_arg;   // whole-second part of -t (7 for 7.3)
    int max_last_nano = (int)((t_arg - max_seconds) * NANO_IN_SEC + 0.5);   // fraction part in nanoseconds (300000000 for 7.3)

    int worker_seconds = 1 + rand() % max_seconds;   // 1 up to the whole-second part
    int worker_nano;
    if (worker_seconds == max_seconds) {
        worker_nano = rand() % (max_last_nano + 1);   // top second: stay within -t
    } else {
        worker_nano = rand() % NANO_IN_SEC;   // any other second: any nanoseconds
    }

    pid_t worker_pid = fork();
    if (worker_pid == -1) {
        perror("OSS: fork failed");
        cleanup_and_exit(1);
    } else if (worker_pid == 0) {
        // child process: becomes worker
        char seconds_str[16];
        char nano_str[16];
        snprintf(seconds_str, sizeof(seconds_str), "%d", worker_seconds);
        snprintf(nano_str, sizeof(nano_str), "%d", worker_nano);

        execlp("./worker", "worker", seconds_str, nano_str, (char *)nullptr);
        perror("OSS: execlp failed");
        exit(1);
    }

    process_table[slot].occupied = 1;
    process_table[slot].pid = worker_pid;
    process_table[slot].start_seconds = sys_clock[0];
    process_table[slot].start_nano = sys_clock[1];

    last_launch_seconds = sys_clock[0];
    last_launch_nano = sys_clock[1];

    num_running++;
    total_launched++;
    oss_print("OSS: Launching Process P%d (PID %d) at time %d:%d\n",
              slot, worker_pid, process_table[slot].start_seconds, process_table[slot].start_nano);
}

// returns the next occupied, unblocked table entry after the last one messaged (wrapping around), or -1 if none
int next_worker_slot() {
    for (int step = 1; step <= MAX_PROC; step++) {
        int idx = (last_slot_messaged + step) % MAX_PROC;
        if (process_table[idx].occupied && !process_table[idx].blocked) {
            return idx;
        }
    }
    return -1;
}

// gives one instance of resource r to the worker in this table entry
void grant_resource(int slot, int r) {
    available[r]--;
    process_table[slot].resources_held[r]++;
    total_granted++;
    if (VERBOSE) {
        oss_print("OSS granting P%d request R%d at time %d:%d\n", slot, r, sys_clock[0], sys_clock[1]);
        if (total_granted % 20 == 0) {
            print_allocated();
        }
    }
}

/* goes through the blocked queue once, in order; a worker whose resource is free
   gets it and is unblocked, and the rest go back in the queue */
void unblock_workers() {
    int count = blocked_queue.size();   // check each waiting worker once
    for (int i = 0; i < count; i++) {
        int slot = blocked_queue.front();
        blocked_queue.pop_front();
        int r = process_table[slot].requested_resource;
        if (available[r] > 0) {
            process_table[slot].blocked = 0;
            if (VERBOSE) {
                oss_print("OSS unblocking P%d, R%d is now available at time %d:%d\n",
                          slot, r, sys_clock[0], sys_clock[1]);
            }
            grant_resource(slot, r);   // its next message from oss tells it the request went through
        } else {
            blocked_queue.push_back(slot);
        }
    }
}

/* removes a worker from the system: gives back everything it holds, waits for it
   to exit, and clears its table entry */
void remove_worker(int slot) {
    std::string released = "";   // list of what it gave back, for the log
    for (int r = 0; r < NUM_RESOURCES; r++) {
        int count = process_table[slot].resources_held[r];
        if (count > 0) {
            available[r] += count;
            if (released != "") {
                released += ", ";
            }
            released += "R" + std::to_string(r) + ":" + std::to_string(count);
        }
    }
    if (released == "") {
        released = "none";
    }
    oss_print("        Resources released are as follows: %s\n", released.c_str());
    waitpid(process_table[slot].pid, nullptr, 0);   // give it time to clear out of the system
    process_table[slot] = {};   // reset every field of the entry to 0
    num_running--;
}

/* handles a worker's reply: r+1 requests resource r, -(r+1) releases it,
   and 0 means it is terminating */
void handle_reply(int slot, int reply) {
    if (reply > 0) {
        int r = reply - 1;   // resource being requested
        total_requests++;
        if (VERBOSE) {
            oss_print("OSS has detected Process P%d requesting R%d at time %d:%d\n",
                      slot, r, sys_clock[0], sys_clock[1]);
        }
        if (available[r] > 0) {
            grant_resource(slot, r);
            granted_immediately++;
        } else {
            // not available: no reply, so the worker waits in the blocked queue
            process_table[slot].blocked = 1;
            process_table[slot].requested_resource = r;
            blocked_queue.push_back(slot);
            if (VERBOSE) {
                oss_print("OSS: no R%d available, P%d waits at time %d:%d\n", r, slot, sys_clock[0], sys_clock[1]);
            }
        }
    } else if (reply < 0) {
        int r = -reply - 1;   // resource being released
        available[r]++;
        process_table[slot].resources_held[r]--;
        if (VERBOSE) {
            oss_print("OSS has acknowledged Process P%d releasing R%d at time %d:%d\n",
                      slot, r, sys_clock[0], sys_clock[1]);
        }
    } else {
        // terminating: give back everything it holds
        oss_print("OSS: Process P%d terminating at time %d:%d\n", slot, sys_clock[0], sys_clock[1]);
        remove_worker(slot);
    }
}

/* deadlock detection, based on the algorithm in the lecture notes: pretend each worker
   that can get what it is waiting for runs to the end and gives back everything it holds;
   workers that can never finish this way are deadlocked. Marks them in deadlocked[] and
   returns how many there are */
int find_deadlocked(bool deadlocked[]) {
    int work[NUM_RESOURCES];   // resources that would be free as workers finish
    bool finish[MAX_PROC];   // true once a worker could finish (empty entries count as finished)
    for (int r = 0; r < NUM_RESOURCES; r++) {
        work[r] = available[r];
    }
    for (int idx = 0; idx < MAX_PROC; idx++) {
        finish[idx] = !process_table[idx].occupied;
    }

    // keep passing over the table until no more workers can finish
    bool progress = true;
    while (progress) {
        progress = false;
        for (int idx = 0; idx < MAX_PROC; idx++) {
            // a worker that isn't blocked is waiting on nothing, so it can finish
            if (!finish[idx] && (!process_table[idx].blocked ||
                                 work[process_table[idx].requested_resource] > 0)) {
                finish[idx] = true;
                for (int r = 0; r < NUM_RESOURCES; r++) {
                    work[r] += process_table[idx].resources_held[r];
                }
                progress = true;
            }
        }
    }

    int count = 0;
    for (int idx = 0; idx < MAX_PROC; idx++) {
        deadlocked[idx] = !finish[idx];
        if (deadlocked[idx]) {
            count++;
        }
    }
    return count;
}

/* picks which deadlocked worker to kill: the one holding the most resources,
   since that frees up the most for the others (lowest entry number on a tie) */
int choose_victim(bool deadlocked[]) {
    int victim = -1;
    int most_held = -1;
    for (int idx = 0; idx < MAX_PROC; idx++) {
        if (deadlocked[idx]) {
            int total = 0;   // instances of all resources this worker holds
            for (int r = 0; r < NUM_RESOURCES; r++) {
                total += process_table[idx].resources_held[r];
            }
            if (total > most_held) {
                most_held = total;
                victim = idx;
            }
        }
    }
    return victim;
}

/* tells a deadlocked worker to terminate (a message of 0), takes it out of the
   blocked queue, and removes it from the system */
void kill_worker(int slot) {
    oss_print("    Killing process P%d:\n", slot);

    msgbuffer buf;
    buf.mtype = process_table[slot].pid;
    buf.intData = 0;   // 0 from oss means terminate
    strcpy(buf.strData, "Terminate");
    if (msgsnd(msqid, &buf, sizeof(msgbuffer) - sizeof(long), 0) == -1) {
        perror("OSS: msgsnd to worker failed");
        cleanup_and_exit(1);
    }

    // take it out of the blocked queue, keeping the others in order
    int count = blocked_queue.size();
    for (int i = 0; i < count; i++) {
        int idx = blocked_queue.front();
        blocked_queue.pop_front();
        if (idx != slot) {
            blocked_queue.push_back(idx);
        }
    }

    remove_worker(slot);
    workers_killed++;
}

// prints the workers marked in deadlocked[], like "P0, P3, P7"
void print_deadlocked(bool deadlocked[]) {
    std::string list = "";   // deadlocked workers, for the log
    for (int idx = 0; idx < MAX_PROC; idx++) {
        if (deadlocked[idx]) {
            if (list != "") {
                list += ", ";
            }
            list += "P" + std::to_string(idx);
        }
    }
    oss_print("    Processes %s deadlocked\n", list.c_str());
}

/* runs deadlock detection; if there is a deadlock, kills one worker at a time
   and checks again, until the deadlock is gone */
void check_for_deadlock() {
    deadlock_checks++;
    oss_print("OSS running deadlock detection at time %d:%d\n", sys_clock[0], sys_clock[1]);
    bool deadlocked[MAX_PROC];   // true for each worker in the deadlock
    int count = find_deadlocked(deadlocked);   // how many workers are deadlocked
    if (count == 0) {
        oss_print("    No deadlock detected.\n");
        return;
    }
    print_deadlocked(deadlocked);
    oss_print("    Attempting to resolve deadlock...\n");
    while (count > 0) {
        kill_worker(choose_victim(deadlocked));
        count = find_deadlocked(deadlocked);
        if (count > 0) {
            print_deadlocked(deadlocked);
        }
    }
    oss_print("    System is no longer in deadlock\n");
}

/*sends one message to the next worker in turn, waits for its reply, 
and handles the reply*/
void message_next_worker() {
    int slot = next_worker_slot();
    if (slot == -1) {
        return;
    }
    last_slot_messaged = slot;
    pid_t worker_pid = process_table[slot].pid;

    // send a message only to this worker
    msgbuffer buf;
    buf.mtype = worker_pid;
    buf.intData = 1;
    strcpy(buf.strData, "Message from oss");

    if (msgsnd(msqid, &buf, sizeof(msgbuffer) - sizeof(long), 0) == -1) {
        perror("OSS: msgsnd to worker failed");
        cleanup_and_exit(1);
    }

    // then read a message, but only one meant for oss
    msgbuffer rcvbuf;
    if (msgrcv(msqid, &rcvbuf, sizeof(msgbuffer), getpid(), 0) == -1) {
        perror("OSS: failed to receive message from worker");
        cleanup_and_exit(1);
    }

    handle_reply(slot, rcvbuf.intData);
}

int main(int argc, char **argv) {
    parse_args(argc, argv);
    start_time = time(nullptr);
    srand(time(nullptr) ^ getpid());   // mix in the PID so two runs in the same second differ

    log_file = fopen(log_name, "w");
    if (log_file == nullptr) {
        perror("OSS: could not open log file");
        exit(1);
    }

    setup_signal_handlers();
    setup_shared_memory();
    setup_message_queue();

    for (int idx = 0; idx < MAX_PROC; idx++) {
        process_table[idx].occupied = 0;
    }
    for (int r = 0; r < NUM_RESOURCES; r++) {
        available[r] = NUM_INSTANCES;   // every instance starts free
    }

    /* each pass: launch a worker if allowed, add 10ms, message the next worker in turn,
       add 10ms; runs until launches have stopped and every worker has finished */
    while (launches_allowed() || num_running > 0) {
        // launch a new worker if still under both limits and the interval has elapsed
        if (launches_allowed() && num_running < s_arg && interval_elapsed()) {
            int slot = find_free_slot();
            if (slot != -1) {
                launch_worker(slot);
            }
        }

        unblock_workers();

        increment_clock();
        message_next_worker();
        increment_clock();

        // print the process table and resource tables every 0.5 simulated seconds
        double since_last_print = (sys_clock[0] - last_print_seconds) +
                                   (sys_clock[1] - last_print_nano) / (double)NANO_IN_SEC;
        if (since_last_print >= 0.5) {
            print_process_table();
            last_print_seconds = sys_clock[0];
            last_print_nano = sys_clock[1];
        }

        // check for deadlock every simulated second
        double since_last_check = (sys_clock[0] - last_check_seconds) +
                                   (sys_clock[1] - last_check_nano) / (double)NANO_IN_SEC;
        if (since_last_check >= 1.0) {
            check_for_deadlock();
            last_check_seconds = sys_clock[0];
            last_check_nano = sys_clock[1];
        }
    }

    // ending report
    oss_print("OSS PID:%d Terminating\n", getpid());
    oss_print("Total workers launched: %d\n", total_launched);
    oss_print("Total resource requests: %d\n", total_requests);
    if (total_requests > 0) {
        oss_print("Requests granted immediately: %d (%.2f%%)\n", granted_immediately,
                  100.0 * granted_immediately / total_requests);
    }
    oss_print("Deadlock detection runs: %d\n", deadlock_checks);
    oss_print("Workers killed to resolve deadlocks: %d\n", workers_killed);

    // get rid of message queue
    if (msgctl(msqid, IPC_RMID, nullptr) == -1) {
        perror("OSS: msgctl to remove message queue failed");
    }
    fclose(log_file);
    shmdt(sys_clock);
    shmctl(clock_sharedID, IPC_RMID, nullptr);
    return 0;
}