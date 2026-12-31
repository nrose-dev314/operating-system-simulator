// oss.cpp
// Author: Nathan Rose
// Date: October 21, 2026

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
#include <deque>
#include <string>

#define CLOCK_KEY_PATH "./oss.cpp"
#define CLOCK_KEY_ID   1
#define NANO_IN_SEC 1000000000
#define NUM_QUEUES 3  // ready queues q0 (highest priority), q1, q2 (lowest)
#define IDLE_STEP_NANO 1000000  // 1ms added to the clock while no worker is ready
#define MIN_DISPATCH_NANO 100  // smallest time oss spends making a scheduling decision
#define MAX_DISPATCH_NANO 10000  // largest time oss spends making a scheduling decision
#define BLOCK_TIME_NANO 200000000  // a blocked worker waits 200ms
#define UNBLOCK_NANO 20000  // time oss spends moving a worker from blocked to ready
#define MAX_PROC 18  // spec allows up to 18 process control blocks
#define REAL_TIME_LIMIT 3  // hard real-time limit in seconds, per spec
#define MAX_LOG_LINES 10000  // stop writing to the log after this many lines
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

// one entry per possible worker slot; the entry number is the worker's simulated PID
struct PCB {
    int occupied;
    pid_t pid;
    int start_seconds;   // time when it was created
    int start_nano;
    int service_seconds;   // total CPU time it has been scheduled
    int service_nano;
    int event_wait_seconds;   // when it becomes unblocked
    int event_wait_nano;
    int blocked;   // 1 if waiting on an event
    int queue_level;   // which ready queue it is in (0, 1, or 2)
};
PCB process_table[MAX_PROC];

// defaults match the example run in the spec's README section
int n_arg = 3;   // -n, total number of workers to launch
int s_arg = 2;   // -s, max number of workers running simultaneously
double t_arg = 4.0;   // -t, upper bound of each worker's total CPU time (random from 0 to -t seconds)
double i_arg = 0.6;   // -i, minimum interval between launching workers
const char *log_name = "log.txt";   // -f, log file for oss output
FILE *log_file = nullptr;   // open log file
int log_lines = 0;   // lines written to the log so far

int total_launched = 0;   // how many workers have been launched so far
int num_running = 0;   // how many workers are currently running
// totals for the ending report, in seconds; every clock increase falls into one of the first three
double running_time = 0;   // time workers spent running, from their replies
double scheduling_time = 0;   // time oss spent dispatching and unblocking
double idle_time = 0;   // time the clock advanced with no worker ready
double total_wait_time = 0;   // finished workers' time in the system not spent running
int total_finished = 0;   // workers that terminated normally

int last_launch_seconds = -100000;   // clock value at the last launch; starts far in the past so the first launch isn't blocked
int last_launch_nano = 0;

int last_print_seconds = 0;   // clock value at the last process table print
int last_print_nano = 0;

const int QUANTUM[NUM_QUEUES] = {25000000, 50000000, 100000000};   // time slice for q0, q1, q2: 25ms, 50ms, 100ms
std::deque<int> ready_queue[NUM_QUEUES];   // table entries waiting in q0, q1, q2, front first
std::deque<int> blocked_queue;   // table entries waiting on an event, earliest wake-up first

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

// converts a seconds/nanoseconds pair to seconds as a decimal number
double to_seconds(int seconds, int nano) {
    return seconds + nano / (double)NANO_IN_SEC;
}

// prints the ending report: times, CPU utilization, and average wait time
void print_report() {
    double total_time = to_seconds(sys_clock[0], sys_clock[1]);   // total simulated time
    oss_print("OSS PID:%d Terminating\n", getpid());
    oss_print("Total workers launched: %d, finished: %d\n", total_launched, total_finished);
    oss_print("Total simulated time: %.9f seconds\n", total_time);
    oss_print("Time workers spent running: %.9f seconds\n", running_time);
    oss_print("Time oss spent scheduling: %.9f seconds\n", scheduling_time);
    oss_print("Time CPU was idle (no worker ready): %.9f seconds\n", idle_time);
    if (total_time > 0) {
        oss_print("CPU utilization: %.2f%%\n", 100 * running_time / total_time);
    }
    if (total_finished > 0) {
        oss_print("Average wait time per finished worker (in a queue or blocked): %.9f seconds\n",
                  total_wait_time / total_finished);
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

// handles both SIGALRM (3-second real-time limit) and SIGINT (ctrl-c)
void signal_handler(int sig) {
    fprintf(stderr, "\nOSS: caught signal %d, terminating all workers and cleaning up\n", sig);
    if (log_file != nullptr && log_lines < MAX_LOG_LINES) {
        fprintf(log_file, "OSS: caught signal %d, terminating all workers and cleaning up\n", sig);
        log_lines++;
    }
    if (sys_clock != nullptr) {
        print_report();   // the spec wants statistics even when stopped early
    }
    cleanup_and_exit(1);
}

void setup_signal_handlers() {
    signal(SIGALRM, signal_handler);
    signal(SIGINT, signal_handler);
    alarm(REAL_TIME_LIMIT);
}

void print_usage(const char *prog) {
    printf("Usage: %s [-h] [-n proc] [-s simul] [-t timelimitForChildren]\n", prog);
    printf("          [-i fractionOfSecondToLaunchChildren] [-f logfile]\n");
    printf("  -n  total workers to launch (default 3)\n");
    printf("  -s  max workers in the system at once, 1 to %d (default 2)\n", MAX_PROC);
    printf("  -t  each worker gets a random total CPU time from 0 up to t seconds (default 4)\n");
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
                if (!parse_double(optarg, &t_arg) || t_arg <= 0.0) {
                    fprintf(stderr, "OSS: -t must be a number greater than 0\n");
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

// adds nanoseconds (under 1 second) to a seconds/nanoseconds pair, carrying into seconds
void add_time(int *seconds, int *nano, int amount) {
    *nano += amount;
    if (*nano >= NANO_IN_SEC) {
        *nano -= NANO_IN_SEC;
        *seconds += 1;
    }
}

// advances the simulated clock by the given nanoseconds (under 1 second)
void increment_clock(int amount) {
    add_time(&sys_clock[0], &sys_clock[1], amount);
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

// true once the clock has reached the given time
bool time_reached(int seconds, int nano) {
    return sys_clock[0] > seconds || (sys_clock[0] == seconds && sys_clock[1] >= nano);
}

// true once at least i_arg simulated seconds have passed since the last launch
bool interval_elapsed() {
    double elapsed = (sys_clock[0] - last_launch_seconds) +
                      (sys_clock[1] - last_launch_nano) / (double)NANO_IN_SEC;
    return elapsed >= i_arg;
}

// prints the queues in the spec's short form, for example: OSS: q0[3,5]q1[1,2]q2[],blocked[]
void print_queues() {
    std::string line = "OSS: ";   // the line being built
    for (int level = 0; level < NUM_QUEUES; level++) {
        line += "q" + std::to_string(level) + "[";
        int count = ready_queue[level].size();   // workers waiting in this queue
        for (int pos = 0; pos < count; pos++) {
            if (pos > 0) {
                line += ",";
            }
            line += std::to_string(ready_queue[level][pos]);
        }
        line += "]";
    }
    line += ",blocked[";
    int blocked_count = blocked_queue.size();   // workers waiting on an event
    for (int pos = 0; pos < blocked_count; pos++) {
        if (pos > 0) {
            line += ",";
        }
        line += std::to_string(blocked_queue[pos]);
    }
    line += "]";
    oss_print("%s\n", line.c_str());
}

// prints the full process table, then the queues (which include the blocked list)
void print_process_table() {
    oss_print("OSS PID:%d SysClockS: %d SysclockNano: %d\n", getpid(), sys_clock[0], sys_clock[1]);
    oss_print("Process Table:\n");
    oss_print("%-6s %-8s %-7s %-6s %-10s %-8s %-10s %-6s %-7s %-7s %s\n",
              "Entry", "Occupied", "PID", "StartS", "StartN", "ServiceS", "ServiceN",
              "Queue", "Blocked", "EventS", "EventN");
    for (int idx = 0; idx < MAX_PROC; idx++) {
        oss_print("%-6d %-8d %-7d %-6d %-10d %-8d %-10d %-6d %-7d %-7d %d\n", idx, process_table[idx].occupied,
                  process_table[idx].pid, process_table[idx].start_seconds, process_table[idx].start_nano,
                  process_table[idx].service_seconds, process_table[idx].service_nano,
                  process_table[idx].queue_level, process_table[idx].blocked,
                  process_table[idx].event_wait_seconds, process_table[idx].event_wait_nano);
    }
    print_queues();
}

// forks and execs a worker with a random total CPU time, filling its process table slot
void launch_worker(int slot) {
    // picks a random total CPU time from 0 up to -t seconds
    double fraction = rand() / (double)RAND_MAX;   // random number from 0 to 1
    double cpu_time = fraction * t_arg;   // random time from 0 to -t seconds
    int worker_seconds = (int)cpu_time;   // whole seconds
    int worker_nano = (int)((cpu_time - worker_seconds) * NANO_IN_SEC);   // leftover part in nanoseconds
    if (worker_seconds == 0 && worker_nano == 0) {
        worker_nano = 1;   // at least 1ns, so a terminating worker can report a negative time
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
    process_table[slot].service_seconds = 0;
    process_table[slot].service_nano = 0;
    process_table[slot].event_wait_seconds = 0;
    process_table[slot].event_wait_nano = 0;
    process_table[slot].blocked = 0;
    process_table[slot].queue_level = 0;

    last_launch_seconds = sys_clock[0];
    last_launch_nano = sys_clock[1];

    num_running++;
    total_launched++;
    ready_queue[0].push_back(slot);   // new workers start at the back of q0
    oss_print("OSS: Generating process with PID %d and putting it in q0 queue at time %d:%d\n",
              slot, process_table[slot].start_seconds, process_table[slot].start_nano);
    print_process_table();
}

// returns the highest-priority queue that has a worker in it, or -1 if all are empty
int highest_ready_queue() {
    for (int level = 0; level < NUM_QUEUES; level++) {
        if (!ready_queue[level].empty()) {
            return level;
        }
    }
    return -1;
}

/* schedules the worker at the front of the given queue: sends it that queue's time slice,
   waits for its reply, adds the time it used to the clock, then moves it to its next queue */
void dispatch_worker(int level) {
    int slot = ready_queue[level].front();   // table entry of the worker being scheduled
    ready_queue[level].pop_front();
    pid_t worker_pid = process_table[slot].pid;
    int quantum = QUANTUM[level];   // 25ms, 50ms, or 100ms depending on the queue

    // time oss spends making the scheduling decision
    int dispatch_time = MIN_DISPATCH_NANO + rand() % (MAX_DISPATCH_NANO - MIN_DISPATCH_NANO + 1);
    increment_clock(dispatch_time);
    scheduling_time += dispatch_time / (double)NANO_IN_SEC;
    oss_print("OSS: Dispatching process with PID %d from q%d at time %d:%d\n",
              slot, level, sys_clock[0], sys_clock[1]);
    oss_print("OSS: total time this dispatch was %d nanoseconds\n", dispatch_time);

    // send a message only to this worker, holding its time slice
    msgbuffer buf;
    buf.mtype = worker_pid;
    buf.intData = quantum;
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

    // positive = time used and still running, negative = time used and terminating
    int used = rcvbuf.intData;
    bool terminating = false;
    if (used < 0) {
        used = -used;
        terminating = true;
    }
    increment_clock(used);
    running_time += used / (double)NANO_IN_SEC;
    add_time(&process_table[slot].service_seconds, &process_table[slot].service_nano, used);
    oss_print("OSS: Receiving that process with PID %d ran for %d nanoseconds\n", slot, used);

    if (terminating) {
        oss_print("OSS: Process with PID %d is terminating at time %d:%d\n",
                  slot, sys_clock[0], sys_clock[1]);
        waitpid(worker_pid, nullptr, 0);   // give it time to clear out of the system

        // wait time = time in the system minus time spent running
        double time_in_system = to_seconds(sys_clock[0], sys_clock[1]) -
                                to_seconds(process_table[slot].start_seconds, process_table[slot].start_nano);
        double time_running = to_seconds(process_table[slot].service_seconds, process_table[slot].service_nano);
        total_wait_time += time_in_system - time_running;
        total_finished++;

        process_table[slot] = {};   // reset every field of the entry to 0
        num_running--;
    } else if (used == quantum) {
        // used its whole slice: move down one queue, or stay at the back of q2
        int next_level = level + 1;
        if (next_level >= NUM_QUEUES) {
            next_level = NUM_QUEUES - 1;
        }
        process_table[slot].queue_level = next_level;
        ready_queue[next_level].push_back(slot);
        oss_print("OSS: Putting process with PID %d into queue %d\n", slot, next_level);
    } else {
        // used only part of its slice: blocked on i/o for 200ms
        oss_print("OSS: not using its entire time quantum\n");
        process_table[slot].blocked = 1;
        process_table[slot].event_wait_seconds = sys_clock[0];
        process_table[slot].event_wait_nano = sys_clock[1];
        add_time(&process_table[slot].event_wait_seconds, &process_table[slot].event_wait_nano,
                 BLOCK_TIME_NANO);
        blocked_queue.push_back(slot);
        oss_print("OSS: Putting process with PID %d into blocked queue\n", slot);
    }
}

/* moves blocked workers whose 200ms wait is over back to the end of q0;
   everyone waits the same 200ms, so the front of the blocked queue always wakes first */
void unblock_workers() {
    while (!blocked_queue.empty()) {
        int slot = blocked_queue.front();   // worker that has waited longest
        if (!time_reached(process_table[slot].event_wait_seconds, process_table[slot].event_wait_nano)) {
            break;   // its wait isn't over, so no one behind it is done either
        }
        blocked_queue.pop_front();
        process_table[slot].blocked = 0;
        process_table[slot].queue_level = 0;
        ready_queue[0].push_back(slot);
        increment_clock(UNBLOCK_NANO);   // moving it takes oss a little time
        scheduling_time += UNBLOCK_NANO / (double)NANO_IN_SEC;
        oss_print("OSS: Unblocking process with PID %d and putting it in q0 at time %d:%d\n",
                  slot, sys_clock[0], sys_clock[1]);
    }
}

int main(int argc, char **argv) {
    parse_args(argc, argv);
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

    /* each pass: launch a worker if allowed, then schedule a ready worker,
       or advance the clock if none is ready */
    while (total_launched < n_arg || num_running > 0) {
        // launch a new worker if still under both limits and the interval has elapsed
        if (total_launched < n_arg && num_running < s_arg && interval_elapsed()) {
            int slot = find_free_slot();
            if (slot != -1) {
                launch_worker(slot);
            }
        }

        unblock_workers();

        int level = highest_ready_queue();
        if (level != -1) {
            print_queues();   // show the queues before each scheduling decision
            dispatch_worker(level);
        } else {
            increment_clock(IDLE_STEP_NANO);   // nothing ready: let time pass
            idle_time += IDLE_STEP_NANO / (double)NANO_IN_SEC;
        }

        // print the process table every 0.5 simulated seconds
        double since_last_print = (sys_clock[0] - last_print_seconds) +
                                   (sys_clock[1] - last_print_nano) / (double)NANO_IN_SEC;
        if (since_last_print >= 0.5) {
            print_process_table();
            last_print_seconds = sys_clock[0];
            last_print_nano = sys_clock[1];
        }
    }

    print_report();

    // get rid of message queue
    if (msgctl(msqid, IPC_RMID, nullptr) == -1) {
        perror("OSS: msgctl to remove message queue failed");
    }
    fclose(log_file);
    shmdt(sys_clock);
    shmctl(clock_sharedID, IPC_RMID, nullptr);
    return 0;
}