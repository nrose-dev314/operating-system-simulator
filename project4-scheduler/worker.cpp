// worker.cpp
// Author: Nathan Rose
// Date: October 21, 2026

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>

#define NANO_IN_SEC 1000000000
#define PERMS 0644  // permissions for the message queue
#define BLOCK_CHANCE 20  // percent chance of blocking on i/o each time it is scheduled

// message sent between oss and workers
typedef struct msgbuffer {
    long mtype;
    char strData[100];
    int intData;
} msgbuffer;

int main(int argc, char **argv) {
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <seconds> <nanoseconds>\n", argv[0]);
        exit(1);
    }

    // total CPU time this worker needs, passed in by oss
    int remaining_seconds = atoi(argv[1]);   // CPU time still left to use
    int remaining_nano = atoi(argv[2]);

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

    printf("WORKER PID:%d PPID:%d CPU time: %d seconds, %d nanoseconds\n",
           getpid(), getppid(), remaining_seconds, remaining_nano);

    srand(getpid());   // seed from the PID so each worker gets different random numbers

    msgbuffer buf;
    bool done = false;  // true once the worker has used all its CPU time

    while (!done) {
        // receive a message, but only one for us
        if (msgrcv(msqid, &buf, sizeof(msgbuffer), getpid(), 0) == -1) {
            perror("Worker: failed to receive message from oss");
            exit(1);
        }
        int quantum = buf.intData;   // time slice oss gave us, in nanoseconds
        int used;   // time this worker uses before replying

        if (remaining_seconds == 0 && remaining_nano <= quantum) {
            // the rest of its CPU time fits in this slice: use it and terminate
            used = remaining_nano;
            done = true;
        } else {
            if (rand() % 100 < BLOCK_CHANCE) {
                used = 1 + rand() % (quantum - 1);   // part of the slice, then blocks on i/o
            } else {
                used = quantum;   // uses the full slice
            }
            remaining_nano -= used;
            if (remaining_nano < 0) {
                remaining_nano += NANO_IN_SEC;
                remaining_seconds -= 1;
            }
        }

        // reply with time used: positive if still running, negative if terminating
        buf.mtype = getppid();
        if (done) {
            buf.intData = -used;
            strcpy(buf.strData, "Worker terminating");
            printf("WORKER PID:%d used %d ns of its %d ns slice and is terminating\n",
                   getpid(), used, quantum);
        } else if (used < quantum) {
            buf.intData = used;
            strcpy(buf.strData, "Worker blocked");
            printf("WORKER PID:%d used %d ns of its %d ns slice and is blocked on i/o\n",
                   getpid(), used, quantum);
        } else {
            buf.intData = used;
            strcpy(buf.strData, "Worker still running");
            printf("WORKER PID:%d used %d ns of its %d ns slice\n", getpid(), used, quantum);
        }

        if (msgsnd(msqid, &buf, sizeof(msgbuffer) - sizeof(long), 0) == -1) {
            perror("Worker: msgsnd to oss failed");
            exit(1);
        }
    }

    return 0;
}
