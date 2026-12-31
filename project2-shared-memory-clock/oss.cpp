#include <cstdio>
#include <cstdlib>
#include <unistd.h>
#include <ctime>
#include <csignal>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/wait.h>

#define CLOCK_KEY_PATH "./oss.cpp"
#define CLOCK_KEY_ID   1
#define NANO_IN_SEC 1000000000
#define CLOCK_INCREMENT_NANO 100000  // 0.1 milliseconds per loop iteration
#define MAX_PROC 20
#define REAL_TIME_LIMIT 60  // hard real-time limit in seconds, per spec

int clock_sharedID = -1;  // shared memory segment ID for the clock
int *sys_clock = nullptr;  // pointer to shared clock: sys_clock[0] = seconds, sys_clock[1] = nanoseconds

// one entry per possible worker slot
struct PCB {
    int occupied;
    pid_t pid;
    int start_seconds;
    int start_nano;
    int end_seconds;   // estimated termination time
    int end_nano;
};
PCB process_table[MAX_PROC];

int n_arg = 0;   // -n, total number of workers to launch
int s_arg = 0;   // -s, max number of workers running simultaneously
float t_arg = 0.0f;   // -t, simulated time limit before oss terminates
float i_arg = 0.0f;   // -i, minimum interval between launching workers

int total_launched = 0;   // how many workers have been launched so far
int num_running = 0;   // how many workers are currently running

int last_launch_seconds = -100000;   // clock value at the last launch; starts far in the past so the first launch isn't blocked
int last_launch_nano = 0;

int last_print_seconds = 0;   // clock value at the last process table print
int last_print_nano = 0;

int combined_seconds = 0;   // total simulated runtime across all finished workers
int combined_nano = 0;

// kills any still-running workers and tears down shared memory;
// shared by both the normal exit path and the signal handlers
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

    exit(exit_code);
}

// handles both SIGALRM (60-second real-time limit) and SIGINT (ctrl-c)
void signal_handler(int sig) {
    fprintf(stderr, "\nOSS: caught signal %d, terminating all workers and cleaning up\n", sig);
    cleanup_and_exit(1);
}

void setup_signal_handlers() {
    signal(SIGALRM, signal_handler);
    signal(SIGINT, signal_handler);
    alarm(REAL_TIME_LIMIT);
}

void parse_args(int argc, char **argv) {
    int opt;  // current option character returned by getopt
    while ((opt = getopt(argc, argv, "hn:s:t:i:")) != -1) {
        switch (opt) {
            case 'h':
                printf("Usage: %s [-n proc] [-s simul] [-t timelimit] [-i interval]\n", argv[0]);
                exit(0);
            case 'n':
                n_arg = atoi(optarg);
                break;
            case 's':
                s_arg = atoi(optarg);
                break;
            case 't':
                t_arg = atof(optarg);
                break;
            case 'i':
                i_arg = atof(optarg);
                break;
            default:
                fprintf(stderr, "Unknown option\n");
                exit(1);
        }
    }
}

void setup_shared_memory() {
    key_t shm_key = ftok(CLOCK_KEY_PATH, CLOCK_KEY_ID);  // key used to identify the shared memory segment
    if (shm_key == -1) {
        perror("OSS: ftok failed");
        exit(1);
    }

    clock_sharedID = shmget(shm_key, sizeof(int) * 2, IPC_CREAT | 0700);
    if (clock_sharedID == -1) {
        perror("OSS: shmget failed");
        exit(1);
    }

    sys_clock = (int *)shmat(clock_sharedID, nullptr, 0);
    if (sys_clock == (void *)-1) {
        perror("OSS: shmat failed");
        exit(1);
    }

    sys_clock[0] = 0;
    sys_clock[1] = 0;
}

// advances the simulated clock by a small fixed step each loop iteration
void increment_clock() {
    sys_clock[1] += CLOCK_INCREMENT_NANO;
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

// forks and execs a worker with a randomized time-to-live, filling its process table slot
void launch_worker(int slot) {
    int worker_seconds = (rand() % 5) + 1;          // random 1-5 seconds
    int worker_nano = rand() % NANO_IN_SEC;          // random 0 to just under 1 second

    pid_t worker_pid = fork();
    if (worker_pid == -1) {
        perror("OSS: fork failed");
        exit(1);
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

    int end_seconds = sys_clock[0] + worker_seconds;
    int end_nano = sys_clock[1] + worker_nano;
    if (end_nano >= NANO_IN_SEC) {
        end_nano -= NANO_IN_SEC;
        end_seconds += 1;
    }
    process_table[slot].end_seconds = end_seconds;
    process_table[slot].end_nano = end_nano;

    last_launch_seconds = sys_clock[0];
    last_launch_nano = sys_clock[1];

    num_running++;
    total_launched++;
    printf("OSS: launched worker PID:%d in slot %d, total launched: %d\n", worker_pid, slot, total_launched);
}

// prints the full process table in the format the spec requires
void print_process_table() {
    printf("OSS PID:%d SysClockS: %d SysclockNano: %d\n", getpid(), sys_clock[0], sys_clock[1]);
    printf("Process Table:\n");
    printf("Entry\tOccupied\tPID\tStartSeconds\tStartNano\tEndSeconds\tEndNano\n");
    for (int idx = 0; idx < MAX_PROC; idx++) {
        printf("%d %d %d %d %d %d %d\n", idx, process_table[idx].occupied, process_table[idx].pid,
               process_table[idx].start_seconds, process_table[idx].start_nano,
               process_table[idx].end_seconds, process_table[idx].end_nano);
    }
}

int main(int argc, char **argv) {
    parse_args(argc, argv);
    srand(time(nullptr));

    printf("OSS starting, PID:%d PPID:%d\n", getpid(), getppid());
    printf("Called with:\n-n %d\n-s %d\n-t %.2f\n-i %.2f\n", n_arg, s_arg, t_arg, i_arg);

    setup_signal_handlers();
    setup_shared_memory();

    for (int idx = 0; idx < MAX_PROC; idx++) {
        process_table[idx].occupied = 0;
    }

    /* launches workers up to n_arg total, up to s_arg running at once,
       respecting the minimum interval between launches (i_arg) */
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

        // non-blocking check for a terminated worker
        int status;
        pid_t finished_pid = waitpid(-1, &status, WNOHANG);
        if (finished_pid > 0) {
            for (int idx = 0; idx < MAX_PROC; idx++) {
                if (process_table[idx].occupied && process_table[idx].pid == finished_pid) {
                    int run_seconds = sys_clock[0] - process_table[idx].start_seconds;
                    int run_nano = sys_clock[1] - process_table[idx].start_nano;
                    if (run_nano < 0) {
                        run_nano += NANO_IN_SEC;
                        run_seconds -= 1;
                    }
                    combined_seconds += run_seconds;
                    combined_nano += run_nano;
                    if (combined_nano >= NANO_IN_SEC) {
                        combined_nano -= NANO_IN_SEC;
                        combined_seconds += 1;
                    }

                    process_table[idx].occupied = 0;
                    num_running--;
                    break;
                }
            }
            printf("OSS: worker PID:%d has terminated\n", finished_pid);
        }

        // launch a new worker if still under both limits and the interval has elapsed
        if (total_launched < n_arg && num_running < s_arg && interval_elapsed()) {
            int slot = find_free_slot();
            if (slot != -1) {
                launch_worker(slot);
            }
        }
    }

    printf("OSS PID:%d Terminating\n", getpid());
    printf("%d workers were launched and terminated\n", total_launched);
    printf("Workers ran for a total of: ");
    printf("%d seconds and %d nanoseconds.\n", combined_seconds, combined_nano);

    shmdt(sys_clock);
    shmctl(clock_sharedID, IPC_RMID, nullptr);
    return 0;
}