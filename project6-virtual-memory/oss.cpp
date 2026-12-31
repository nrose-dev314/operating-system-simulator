// oss.cpp
// Author: Nathan Rose
// Date: November 19, 2026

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
#include "memory.h"

#define CLOCK_KEY_PATH "./oss.cpp"
#define CLOCK_KEY_ID   1
#define NANO_IN_SEC 1000000000
#define CLOCK_STEP_NANO 10000000  // 10ms, added before and after messaging a worker
#define HIT_TIME_NANO 100  // 100ns added for a request with no page fault
#define DISK_TIME_NANO 14000000  // 14ms for the device to read or write a page
#define MAX_PROC 18  // most workers in the system at once
#define REAL_TIME_LIMIT 5  // stop launching new workers after more than 5 real seconds
#define MAX_LOG_LINES 10000  // stop writing to the log after this many lines
#define VERBOSE 1  // 1 = log every memory request; 0 = leave those out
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
    int event_wait_seconds;   // when its page will be brought in, if blocked
    int event_wait_nano;
    int blocked;   // 1 if waiting on a page fault
    int page_table[PAGES_PER_PROC];   // frame holding each page, -1 if not in memory
    int fault_address;   // the request that page faulted, kept until it is done
    bool fault_is_write;
    int request_seconds;   // clock time it made that request
    int request_nano;
    int access_count;   // memory requests finished, for effective access time
    long long access_time_nano;   // total time those requests took
};
PCB process_table[MAX_PROC];

// one entry per frame of physical memory
struct FrameTable {
    int occupied;
    int process;   // process table entry whose page is here, -1 if empty
    int page;   // which of that process's pages is here, -1 if empty
    bool dirty_bit;   // set when the frame is written to
    int lru_seconds;   // clock time the frame was last referenced
    int lru_nano;
};
FrameTable frame_table[NUM_FRAMES];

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
std::deque<int> device_queue;   // device queue of workers waiting on a page fault, head is served first
time_t start_time;   // real time oss started, for the 5-second launch limit

int total_requests = 0;   // memory requests from all workers
int total_reads = 0;
int total_writes = 0;
int total_page_faults = 0;   // requests for a page that wasn't in a frame
int dirty_bit_flips = 0;   // times a frame's dirty bit went from 0 to 1

int last_launch_seconds = -100000;   // clock value at the last launch; starts far in the past so the first launch isn't blocked
int last_launch_nano = 0;

int last_print_seconds = 0;   // clock value at the last process table print
int last_print_nano = 0;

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
            waitpid(process_table[idx].pid, nullptr, 0);   // collect it so it doesn't stay a zombie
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

// advances the simulated clock by the given nanoseconds
void add_to_clock(int nano) {
    sys_clock[1] += nano;
    while (sys_clock[1] >= NANO_IN_SEC) {
        sys_clock[1] -= NANO_IN_SEC;
        sys_clock[0] += 1;
    }
}

// advances the simulated clock by 10ms
void increment_clock() {
    add_to_clock(CLOCK_STEP_NANO);
}

// sets every page of this entry's page table to -1 (not in memory)
void clear_page_table(int slot) {
    for (int page = 0; page < PAGES_PER_PROC; page++) {
        process_table[slot].page_table[page] = -1;
    }
}

// marks every frame as empty
void setup_frame_table() {
    for (int frame = 0; frame < NUM_FRAMES; frame++) {
        frame_table[frame].occupied = 0;
        frame_table[frame].process = -1;
        frame_table[frame].page = -1;
        frame_table[frame].dirty_bit = false;
        frame_table[frame].lru_seconds = 0;
        frame_table[frame].lru_nano = 0;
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

// prints each blocked worker
void print_blocked() {
    oss_print("Processes blocked:\n");
    int count = 0;
    for (int idx = 0; idx < MAX_PROC; idx++) {
        if (process_table[idx].occupied && process_table[idx].blocked) {
            oss_print("    P%d: Waiting on page %d\n", idx, process_table[idx].fault_address / PAGE_SIZE);
            count++;
        }
    }
    if (count == 0) {
        oss_print("    none\n");
    }
}

// prints the frame table and the page table of each worker in the system
void print_memory_map() {
    oss_print("Current memory layout at time %d:%d is:\n", sys_clock[0], sys_clock[1]);
    oss_print("          %-9s %-9s %-8s %-5s %-6s %s\n", "Occupied", "DirtyBit", "Process", "Page", "LRUs", "LRUn");
    for (int frame = 0; frame < NUM_FRAMES; frame++) {
        FrameTable &f = frame_table[frame];
        oss_print("Frame %-3d %-9s %-9d %-8d %-5d %-6d %d\n", frame, f.occupied ? "Yes" : "No",
                  f.dirty_bit, f.process, f.page, f.lru_seconds, f.lru_nano);
    }
    for (int idx = 0; idx < MAX_PROC; idx++) {
        if (process_table[idx].occupied) {
            std::string pages = "";   // this worker's page table on one line
            for (int page = 0; page < PAGES_PER_PROC; page++) {
                pages += std::to_string(process_table[idx].page_table[page]) + " ";
            }
            oss_print("P%d page table: [ %s]\n", idx, pages.c_str());
        }
    }
}

// prints the process table and the blocked list
void print_process_table() {
    oss_print("OSS PID:%d SysClockS: %d SysclockNano: %d\n", getpid(), sys_clock[0], sys_clock[1]);
    oss_print("Process Table:\n");
    oss_print("%-6s %-8s %-7s %-6s %-10s %s\n", "Entry", "Occupied", "PID", "StartS", "StartN", "Blocked");
    for (int idx = 0; idx < MAX_PROC; idx++) {
        oss_print("%-6d %-8d %-7d %-6d %-10d %d\n", idx, process_table[idx].occupied,
                  process_table[idx].pid, process_table[idx].start_seconds, process_table[idx].start_nano,
                  process_table[idx].blocked);
    }
    print_blocked();
    print_memory_map();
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
    clear_page_table(slot);   // none of its pages are in memory yet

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

// returns the first empty frame, or -1 if memory is full
int find_empty_frame() {
    for (int frame = 0; frame < NUM_FRAMES; frame++) {
        if (!frame_table[frame].occupied) {
            return frame;
        }
    }
    return -1;
}

// returns the least recently used frame (the oldest timestamp)
int find_lru_frame() {
    int lru = 0;
    for (int frame = 1; frame < NUM_FRAMES; frame++) {
        FrameTable &f = frame_table[frame];
        FrameTable &oldest = frame_table[lru];
        if (f.lru_seconds < oldest.lru_seconds ||
           (f.lru_seconds == oldest.lru_seconds && f.lru_nano < oldest.lru_nano)) {
            lru = frame;
        }
    }
    return lru;
}

// empties a frame and tells its old owner's page table the page is gone
void clear_frame(int frame) {
    FrameTable &f = frame_table[frame];
    if (f.occupied) {
        process_table[f.process].page_table[f.page] = -1;
    }
    f.occupied = 0;
    f.process = -1;
    f.page = -1;
    f.dirty_bit = false;
    f.lru_seconds = 0;
    f.lru_nano = 0;
}

// puts this worker's page in the frame; the dirty bit starts at 0
void load_page(int slot, int page, int frame) {
    FrameTable &f = frame_table[frame];
    f.occupied = 1;
    f.process = slot;
    f.page = page;
    f.dirty_bit = false;
    process_table[slot].page_table[page] = frame;
}

// marks the frame as just used, and as dirty on a write
void use_frame(int frame, bool is_write) {
    FrameTable &f = frame_table[frame];
    f.lru_seconds = sys_clock[0];
    f.lru_nano = sys_clock[1];
    if (is_write && !f.dirty_bit) {
        f.dirty_bit = true;
        dirty_bit_flips++;
    }
}

// nanoseconds from the given clock time until now
long long nano_since(int seconds, int nano) {
    return (long long)(sys_clock[0] - seconds) * NANO_IN_SEC + (sys_clock[1] - nano);
}

// true once the clock has reached this worker's event time
bool event_time_reached(int slot) {
    PCB &p = process_table[slot];
    return sys_clock[0] > p.event_wait_seconds ||
          (sys_clock[0] == p.event_wait_seconds && sys_clock[1] >= p.event_wait_nano);
}

// the worker now at the head of the device queue gets its page 14ms from now
void start_device(int slot) {
    PCB &p = process_table[slot];
    p.event_wait_seconds = sys_clock[0];
    p.event_wait_nano = sys_clock[1] + DISK_TIME_NANO;
    if (p.event_wait_nano >= NANO_IN_SEC) {
        p.event_wait_nano -= NANO_IN_SEC;
        p.event_wait_seconds += 1;
    }
}

// counts one finished memory request toward this worker's effective access time
void record_access(int slot) {
    PCB &p = process_table[slot];
    p.access_count++;
    p.access_time_nano += nano_since(p.request_seconds, p.request_nano);
}

/* once the head of the device queue has waited its 14ms, swaps its page
   into a frame, finishes its request, and unblocks it */
void check_device_queue() {
    if (device_queue.empty() || !event_time_reached(device_queue.front())) {
        return;
    }
    int slot = device_queue.front();
    device_queue.pop_front();
    PCB &p = process_table[slot];
    int page = p.fault_address / PAGE_SIZE;

    int frame = find_empty_frame();
    if (frame == -1) {
        frame = find_lru_frame();
        if (VERBOSE) {
            oss_print("OSS: Clearing frame %d and swapping in P%d page %d\n", frame, slot, page);
        }
        if (frame_table[frame].dirty_bit) {
            // the old page was changed, so it has to be written out first
            add_to_clock(DISK_TIME_NANO);
            if (VERBOSE) {
                oss_print("OSS: Dirty bit of frame %d set, adding additional time to the clock\n", frame);
            }
        }
        clear_frame(frame);
    } else if (VERBOSE) {
        oss_print("OSS: Swapping P%d page %d into empty frame %d\n", slot, page, frame);
    }
    load_page(slot, page, frame);

    use_frame(frame, p.fault_is_write);
    add_to_clock(HIT_TIME_NANO);
    record_access(slot);
    p.blocked = 0;   // its next message from oss tells it the request went through
    if (VERBOSE) {
        oss_print("OSS: Indicating to P%d that %s has happened to address %d at time %d:%d\n", slot,
                  p.fault_is_write ? "write" : "read", p.fault_address, sys_clock[0], sys_clock[1]);
    }

    if (!device_queue.empty()) {
        start_device(device_queue.front());
    }
}

/* if every worker is waiting on the device, jumps the clock to when the head
   of the queue is done, so the system doesn't sit idle */
void check_all_blocked() {
    if (num_running == 0 || device_queue.empty() || next_worker_slot() != -1) {
        return;
    }
    int slot = device_queue.front();
    if (!event_time_reached(slot)) {
        sys_clock[0] = process_table[slot].event_wait_seconds;
        sys_clock[1] = process_table[slot].event_wait_nano;
        oss_print("OSS: All workers blocked, advancing clock to %d:%d\n", sys_clock[0], sys_clock[1]);
    }
}

// removes a worker from the system: waits for it to exit and clears its table entry
void remove_worker(int slot) {
    // free the frames this worker was using
    for (int frame = 0; frame < NUM_FRAMES; frame++) {
        if (frame_table[frame].occupied && frame_table[frame].process == slot) {
            clear_frame(frame);
        }
    }
    waitpid(process_table[slot].pid, nullptr, 0);   // give it time to clear out of the system
    process_table[slot] = {};   // reset every field of the entry to 0
    clear_page_table(slot);   // 0 is a real frame, so empty pages go back to -1
    num_running--;
}

/* handles a worker's reply: address+1 is a read, -(address+1) is a write,
   and 0 means it is terminating */
void handle_reply(int slot, int reply) {
    if (reply == 0) {
        oss_print("OSS: Process P%d terminating at time %d:%d\n", slot, sys_clock[0], sys_clock[1]);
        // effective memory access time = average time per request, faults included
        PCB &p = process_table[slot];
        if (p.access_count > 0) {
            oss_print("    P%d effective memory access time: %lld ns over %d requests\n", slot,
                      p.access_time_nano / p.access_count, p.access_count);
        } else {
            oss_print("    P%d effective memory access time: none, it made no requests\n", slot);
        }
        remove_worker(slot);
        return;
    }

    bool is_write = reply < 0;
    int address;
    if (is_write) {
        address = -reply - 1;
        total_writes++;
    } else {
        address = reply - 1;
        total_reads++;
    }
    total_requests++;

    if (VERBOSE) {
        oss_print("OSS: P%d requesting %s of address %d at time %d:%d\n", slot,
                  is_write ? "write" : "read", address, sys_clock[0], sys_clock[1]);
    }

    PCB &p = process_table[slot];
    p.request_seconds = sys_clock[0];
    p.request_nano = sys_clock[1];

    // the page number is the address divided by the page size
    int page = address / PAGE_SIZE;
    int frame = p.page_table[page];

    if (frame == -1) {
        // page fault: no reply, so the worker waits in the device queue
        total_page_faults++;
        if (VERBOSE) {
            oss_print("OSS: Address %d is not in a frame, pagefault\n", address);
        }
        p.blocked = 1;
        p.fault_address = address;
        p.fault_is_write = is_write;
        device_queue.push_back(slot);
        if (device_queue.size() == 1) {
            start_device(slot);   // nobody ahead of it, so the device starts now
        }
        return;
    }

    use_frame(frame, is_write);
    add_to_clock(HIT_TIME_NANO);
    record_access(slot);
    if (VERBOSE) {
        if (is_write) {
            oss_print("OSS: Address %d in frame %d, writing data to frame at time %d:%d\n",
                      address, frame, sys_clock[0], sys_clock[1]);
        } else {
            oss_print("OSS: Address %d in frame %d, giving data to P%d at time %d:%d\n",
                      address, frame, slot, sys_clock[0], sys_clock[1]);
        }
    }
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
        clear_page_table(idx);
    }
    setup_frame_table();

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

        check_all_blocked();
        check_device_queue();

        increment_clock();
        message_next_worker();
        increment_clock();

        // print the process table every 0.5 simulated seconds
        double since_last_print = (sys_clock[0] - last_print_seconds) +
                                   (sys_clock[1] - last_print_nano) / (double)NANO_IN_SEC;
        if (since_last_print >= 0.5) {
            print_process_table();
            last_print_seconds = sys_clock[0];
            last_print_nano = sys_clock[1];
        }
    }

    // ending report
    oss_print("OSS PID:%d Terminating\n", getpid());
    oss_print("Total workers launched: %d\n", total_launched);
    oss_print("Total memory requests: %d\n", total_requests);
    oss_print("Total reads: %d\n", total_reads);
    oss_print("Total writes: %d\n", total_writes);
    oss_print("Total page faults: %d\n", total_page_faults);
    oss_print("Total dirty bit flips: %d\n", dirty_bit_flips);
    if (total_requests > 0) {
        oss_print("Page fault percentage: %.2f%%\n", 100.0 * total_page_faults / total_requests);
    }

    // get rid of message queue
    if (msgctl(msqid, IPC_RMID, nullptr) == -1) {
        perror("OSS: msgctl to remove message queue failed");
    }
    fclose(log_file);
    shmdt(sys_clock);
    shmctl(clock_sharedID, IPC_RMID, nullptr);
    return 0;
}
