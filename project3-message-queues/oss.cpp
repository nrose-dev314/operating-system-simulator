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

#define CLOCK_KEY_PATH "./oss.cpp"
#define CLOCK_KEY_ID   1
#define NANO_IN_SEC 1000000000
#define CLOCK_ROUND_NANO 250000000  // 250ms, split evenly among running workers each loop
#define MAX_PROC 20
#define REAL_TIME_LIMIT 60  // hard real-time limit in seconds, per spec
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

// one entry per possible worker slot
struct PCB {
    int occupied;
    pid_t pid;
    int start_seconds;
    int start_nano;
    int end_seconds;   // estimated termination time
    int end_nano;
    int messages_sent;   // total times oss sent a message to this worker
};
PCB process_table[MAX_PROC];

// defaults match the example run in the spec's README section
int n_arg = 3;   // -n, total number of workers to launch
int s_arg = 2;   // -s, max number of workers running simultaneously
double t_arg = 4.0;   // -t, upper bound of each worker's run time (random from 1 to -t seconds)
double i_arg = 0.6;   // -i, minimum interval between launching workers
const char *log_name = "log.txt";   // -f, log file for oss output
FILE *log_file = nullptr;   // open log file

int total_launched = 0;   // how many workers have been launched so far
int num_running = 0;   // how many workers are currently running
int total_messages_sent = 0;   // total messages oss has sent to all workers, for the ending report

int last_launch_seconds = -100000;   // clock value at the last launch; starts far in the past so the first launch isn't blocked
int last_launch_nano = 0;

int last_print_seconds = 0;   // clock value at the last process table print
int last_print_nano = 0;

int last_slot_messaged = -1;   // table entry oss last sent a message to; used to pick the next one in turn

// prints oss output to both the screen and the log file, same format as printf
void oss_print(const char *format, ...) {
    va_list args;
    va_start(args, format);
    vprintf(format, args);
    va_end(args);

    if (log_file != nullptr) {
        va_start(args, format);
        vfprintf(log_file, format, args);
        va_end(args);
        fflush(log_file);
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

// handles both SIGALRM (60-second real-time limit) and SIGINT (ctrl-c)
void signal_handler(int sig) {
    fprintf(stderr, "\nOSS: caught signal %d, terminating all workers and cleaning up\n", sig);
    if (log_file != nullptr) {
        fprintf(log_file, "OSS: caught signal %d, terminating all workers and cleaning up\n", sig);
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

/* advances the simulated clock by 250ms divided by the number of running workers
 (the full 250ms when none are running, to avoid dividing by zero) */
void increment_clock() {
    int increment = CLOCK_ROUND_NANO;
    if (num_running > 0) {
        increment = CLOCK_ROUND_NANO / num_running;
    }
    sys_clock[1] += increment;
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

// prints the full process table in the format the spec requires
void print_process_table() {
    oss_print("OSS PID:%d SysClockS: %d SysclockNano: %d\n", getpid(), sys_clock[0], sys_clock[1]);
    oss_print("Process Table:\n");
    oss_print("%-6s %-8s %-7s %-6s %-10s %-8s %-10s %s\n",
              "Entry", "Occupied", "PID", "StartS", "StartN", "EndingTS", "EndingTN", "MessagesSent");
    for (int idx = 0; idx < MAX_PROC; idx++) {
        oss_print("%-6d %-8d %-7d %-6d %-10d %-8d %-10d %d\n", idx, process_table[idx].occupied,
                  process_table[idx].pid, process_table[idx].start_seconds, process_table[idx].start_nano,
                  process_table[idx].end_seconds, process_table[idx].end_nano,
                  process_table[idx].messages_sent);
    }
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

    // estimated end = start + worker's time, added once for each worker sharing turns (counting this one)
    int end_seconds = sys_clock[0];
    int end_nano = sys_clock[1];
    for (int count = 0; count < num_running + 1; count++) {
        end_seconds += worker_seconds;
        end_nano += worker_nano;
        if (end_nano >= NANO_IN_SEC) {
            end_nano -= NANO_IN_SEC;
            end_seconds += 1;
        }
    }
    process_table[slot].end_seconds = end_seconds;
    process_table[slot].end_nano = end_nano;
    process_table[slot].messages_sent = 0;

    last_launch_seconds = sys_clock[0];
    last_launch_nano = sys_clock[1];

    num_running++;
    total_launched++;
    oss_print("OSS: Launching worker %d PID %d at time %d:%d\n",
              slot, worker_pid, process_table[slot].start_seconds, process_table[slot].start_nano);
    print_process_table();
}

// returns the next occupied table entry after the last one messaged (wrapping around), or -1 if none
int next_worker_slot() {
    for (int step = 1; step <= MAX_PROC; step++) {
        int idx = (last_slot_messaged + step) % MAX_PROC;
        if (process_table[idx].occupied) {
            return idx;
        }
    }
    return -1;
}

/*sends one message to the next worker in turn, waits for its reply, 
and clears its entry if it's terminating*/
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

    oss_print("OSS: Sending message to worker %d PID %d at time %d:%d\n",
              slot, worker_pid, sys_clock[0], sys_clock[1]);
    if (msgsnd(msqid, &buf, sizeof(msgbuffer) - sizeof(long), 0) == -1) {
        perror("OSS: msgsnd to worker failed");
        cleanup_and_exit(1);
    }
    process_table[slot].messages_sent++;
    total_messages_sent++;

    // then read a message, but only one meant for oss
    msgbuffer rcvbuf;
    if (msgrcv(msqid, &rcvbuf, sizeof(msgbuffer), getpid(), 0) == -1) {
        perror("OSS: failed to receive message from worker");
        cleanup_and_exit(1);
    }
    oss_print("OSS: Receiving message from worker %d PID %d at time %d:%d\n",
              slot, worker_pid, sys_clock[0], sys_clock[1]);

    // 0 means the worker is terminating
    if (rcvbuf.intData == 0) {
        oss_print("OSS: Worker %d PID %d is planning to terminate.\n", slot, worker_pid);
        waitpid(worker_pid, nullptr, 0);   // give it time to clear out of the system
        process_table[slot] = {};   // reset every field of the entry to 0
        num_running--;
    }
}

int main(int argc, char **argv) {
    parse_args(argc, argv);
    srand(time(nullptr));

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

    /* each pass: advance the clock, message the next worker in turn, and launch
       workers up to n_arg total, s_arg at once, at least i_arg apart */
    while (total_launched < n_arg || num_running > 0) {
        increment_clock();

        // print the process table every 0.5 simulated seconds
        double since_last_print = (sys_clock[0] - last_print_seconds) +
                                   (sys_clock[1] - last_print_nano) / (double)NANO_IN_SEC;
        if (since_last_print >= 0.5) {
            print_process_table();
            last_print_seconds = sys_clock[0];
            last_print_nano = sys_clock[1];
        }

        message_next_worker();

        // launch a new worker if still under both limits and the interval has elapsed
        if (total_launched < n_arg && num_running < s_arg && interval_elapsed()) {
            int slot = find_free_slot();
            if (slot != -1) {
                launch_worker(slot);
            }
        }
    }

    // ending report
    oss_print("OSS PID:%d Terminating\n", getpid());
    oss_print("Total workers launched: %d\n", total_launched);
    oss_print("Total messages sent by oss: %d\n", total_messages_sent);

    // get rid of message queue
    if (msgctl(msqid, IPC_RMID, nullptr) == -1) {
        perror("OSS: msgctl to remove message queue failed");
    }
    fclose(log_file);
    shmdt(sys_clock);
    shmctl(clock_sharedID, IPC_RMID, nullptr);
    return 0;
}