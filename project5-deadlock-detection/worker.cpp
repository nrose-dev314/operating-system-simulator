// worker.cpp
// Author: Nathan Rose
// Date: November 3, 2026

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/msg.h>
#include "resources.h"

#define CLOCK_KEY_PATH "./oss.cpp"
#define CLOCK_KEY_ID   1
#define NANO_IN_SEC 1000000000
#define PERMS 0644  // permissions for the message queue
#define REQUEST_CHANCE 70  // percent chance of requesting instead of releasing

// message sent between oss and workers
typedef struct msgbuffer {
    long mtype;
    char strData[100];
    int intData;
} msgbuffer;

/* picks one resource to request or release; returns r+1 to request resource r,
   or -(r+1) to release it, and updates what this worker holds */
int choose_resource(int held[]) {
    bool can_request = false;   // true if some resource is under the max
    bool can_release = false;   // true if it holds at least one resource
    for (int r = 0; r < NUM_RESOURCES; r++) {
        if (held[r] < NUM_INSTANCES) {
            can_request = true;
        }
        if (held[r] > 0) {
            can_release = true;
        }
    }

    bool request;   // true to request, false to release
    if (!can_release) {
        request = true;   // holds nothing, so it has to request
    } else if (!can_request) {
        request = false;   // holds the max of everything, so it has to release
    } else {
        request = rand() % 100 < REQUEST_CHANCE;
    }
    int r;   // the resource chosen
    if (request) {
        do {
            r = rand() % NUM_RESOURCES;
        } while (held[r] == NUM_INSTANCES);
        held[r]++;   // oss only replies again once it has been granted
        return r + 1;
    }
    do {
        r = rand() % NUM_RESOURCES;
    } while (held[r] == 0);
    held[r]--;
    return -(r + 1);
}

// prints the two status lines that start every block of worker output
void print_status(int *sys_clock, int term_seconds, int term_nano) {
    printf("WORKER PID:%d PPID:%d SysClockS: %d SysclockNano: %d\n",
           getpid(), getppid(), sys_clock[0], sys_clock[1]);
    printf("TermTimeS: %d TermTimeNano: %d\n", term_seconds, term_nano);
}

int main(int argc, char **argv) {
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <seconds> <nanoseconds>\n", argv[0]);
        exit(1);
    }

    // time this worker should stay alive, passed in by oss
    int interval_seconds = atoi(argv[1]);
    int interval_nano = atoi(argv[2]);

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

    // get a key for our message queue
    key_t key = ftok("msgq.txt", 1);
    if (key == -1) {
        perror("Worker: ftok for message queue failed");
        exit(1);
    }

    // join the message queue oss created
    int msqid = msgget(key, PERMS);  // message queue ID
    if (msqid == -1) {
        perror("Worker: msgget failed");
        exit(1);
    }

    // termination time = current clock + passed interval, carrying nano -> sec
    int term_seconds = sys_clock[0] + interval_seconds;
    int term_nano = sys_clock[1] + interval_nano;
    if (term_nano >= NANO_IN_SEC) {
        term_nano -= NANO_IN_SEC;
        term_seconds += 1;
    }

    print_status(sys_clock, term_seconds, term_nano);
    printf("--Just Starting\n");

    srand(getpid());   // seed from the PID so each worker gets different random numbers
    int held[NUM_RESOURCES] = {0};   // instances of each resource this worker holds

    msgbuffer buf;
    bool done = false;  // true once the clock reaches the termination time

    while (!done) {
        // receive a message, but only one for us
        if (msgrcv(msqid, &buf, sizeof(msgbuffer), getpid(), 0) == -1) {
            perror("Worker: failed to receive message from oss");
            exit(1);
        }
        // 0 from oss means oss is ending this worker to break a deadlock; no reply needed
        if (buf.intData == 0) {
            print_status(sys_clock, term_seconds, term_nano);
            printf("--Terminated by oss\n");
            break;
        }

        // check the clock against the termination time
        if (sys_clock[0] > term_seconds ||
           (sys_clock[0] == term_seconds && sys_clock[1] >= term_nano)) {
            done = true;
        }

        if (done) {
            print_status(sys_clock, term_seconds, term_nano);
            printf("--Terminating\n");
        }

        // now send a message back to oss: request or release one resource, or 0 = terminating
        buf.mtype = getppid();
        if (done) {
            buf.intData = 0;
            strcpy(buf.strData, "Worker terminating");
        } else {
            buf.intData = choose_resource(held);
            strcpy(buf.strData, "Worker request or release");
        }

        if (msgsnd(msqid, &buf, sizeof(msgbuffer) - sizeof(long), 0) == -1) {
            perror("Worker: msgsnd to oss failed");
            exit(1);
        }
    }

    shmdt(sys_clock);
    return 0;
}
