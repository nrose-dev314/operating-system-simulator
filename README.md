# Operating System Simulator

Six projects from my Fall 2026 Operating Systems course that build an operating system simulator in C++ on Linux. An `oss` process plays the operating system: it launches and manages `worker` processes, keeps a simulated system clock in shared memory, and talks to its workers through message queues. Each project builds on the one before it, ending with a scheduler, deadlock detection and virtual memory.

| Project | What it does | Key concepts |
|---|---|---|
| [1. Process launcher](project1-process-launcher) | Launches a set number of child processes, keeping only so many running at once | `fork`, `exec`, `wait`, command-line options with `getopt` |
| [2. Shared memory clock](project2-shared-memory-clock) | `oss` keeps a simulated clock in shared memory and tracks workers in a process table | Shared memory, process control blocks, signal handling (timeouts and Ctrl-C) |
| [3. Message queues](project3-message-queues) | `oss` and its workers take turns through messages, with all activity written to a log file | System V message queues, interprocess communication |
| [4. Scheduler](project4-scheduler) | Schedules workers across three priority queues with different time slices, plus a blocked queue for workers waiting on events | Multi-level feedback queue scheduling, time quantums, blocking |
| [5. Deadlock detection](project5-deadlock-detection) | Workers request and release shared resources; every simulated second `oss` detects deadlocks and resolves them | Resource allocation, deadlock detection and recovery |
| [6. Virtual memory](project6-virtual-memory) | Workers read and write memory addresses; `oss` handles page faults with a device queue and replaces frames using LRU | Paging, page faults, LRU page replacement, dirty bits |

## Building and running

Each project builds on Linux with `g++` and `make`:

```bash
cd project6-virtual-memory
make
./oss -n 10 -s 5 -t 4 -i 0.2 -f log.txt
make clean
```

Each project's `README.txt` lists its options, an example run and any known issues.

## About this coursework

These were written as coursework for my Operating Systems class and tested on a Linux server.

Nathan Rose: [GitHub](https://github.com/nrose-dev314) · [LinkedIn](https://www.linkedin.com/in/nathan-rose-301461322/)
