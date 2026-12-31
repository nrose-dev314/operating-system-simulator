#include <cstdio>
#include <cstdlib>
#include <unistd.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>

#define CLOCK_KEY_PATH "./oss.cpp"
#define CLOCK_KEY_ID   1
#define NANO_IN_SEC 1000000000

int main(int argc, char **argv) {
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <seconds> <nanoseconds>\n", argv[0]);
        exit(1);
    }

    // time this worker should stay alive, passed in by oss
    int interval_seconds = atoi(argv[1]);
    int interval_nano = atoi(argv[2]);

    printf("Worker starting, PID:%d PPID:%d\n", getpid(), getppid());
    printf("Called with:\nInterval: %d seconds, %d nanoseconds\n", interval_seconds, interval_nano);

    // attach to the shared memory clock created by oss
    key_t shm_key = ftok(CLOCK_KEY_PATH, CLOCK_KEY_ID);  // key used to identify the shared memory segment
    if (shm_key == -1) {
        perror("Worker: ftok failed");
        exit(1);
    }

    int clock_sharedID = shmget(shm_key, sizeof(int) * 2, 0700);  // shared memory segment ID for the clock
    if (clock_sharedID == -1) {
        perror("Worker: shmget failed");
        exit(1);
    }

    int *sys_clock = (int *)shmat(clock_sharedID, nullptr, 0);  // pointer to shared clock: sys_clock[0] = seconds, sys_clock[1] = nanoseconds
    if (sys_clock == (void *)-1) {
        perror("Worker: shmat failed");
        exit(1);
    }

    // termination time = current clock + passed interval, carrying nano -> sec
    int term_seconds = sys_clock[0] + interval_seconds;
    int term_nano = sys_clock[1] + interval_nano;
    if (term_nano >= NANO_IN_SEC) {
        term_nano -= NANO_IN_SEC;
        term_seconds += 1;
    }

    printf("WORKER PID:%d PPID:%d\n", getpid(), getppid());
    printf("SysClockS: %d SysclockNano: %d TermTimeS: %d TermTimeNano: %d\n",
           sys_clock[0], sys_clock[1], term_seconds, term_nano);
    printf("--Just Starting\n");

    // busy-loop checking the clock
    int last_printed_second = sys_clock[0];  // tracks the last whole second already printed
    while (true) {
        // termination condition: clock has reached or passed the target time
        if (sys_clock[0] > term_seconds ||
           (sys_clock[0] == term_seconds && sys_clock[1] >= term_nano)) {
            break;
        }
        // print once per whole second that passes while waiting
        if (sys_clock[0] != last_printed_second) {
            last_printed_second = sys_clock[0];
            printf("WORKER PID:%d PPID:%d\n", getpid(), getppid());
            printf("SysClockS: %d SysclockNano: %d TermTimeS: %d TermTimeNano: %d\n",
                   sys_clock[0], sys_clock[1], term_seconds, term_nano);
            printf("--%d seconds have passed since starting\n", sys_clock[0] - (term_seconds - interval_seconds));
        }
    }

    printf("WORKER PID:%d PPID:%d\n", getpid(), getppid());
    printf("SysClockS: %d SysclockNano: %d TermTimeS: %d TermTimeNano: %d\n",
           sys_clock[0], sys_clock[1], term_seconds, term_nano);
    printf("--Terminating\n");

    shmdt(sys_clock);
    return 0;
}