Scheduler
=========

What it does:
   oss acts as a CPU scheduler with three ready queues of different priority. Each queue
   gives a different time slice (25ms, 50ms, 100ms). New workers start in the highest
   priority queue; a worker that uses its whole time slice moves down a level. A worker
   that uses only part of its slice is blocked (as if waiting on I/O) for 200ms in a
   blocked queue, then returns to the top queue. oss
   prints the process table and queues as it runs and reports statistics such as average
   wait time at the end.

   Concepts: multi-level feedback queue scheduling, time quantums, blocked processes

------------------------------------------------------------

Name: Nathan Rose
Date: October 21, 2026
Environment: Linux (opsys), C++ with g++. Code written in VS Code and tested in Ubuntu (WSL2) before final testing on opsys.
How to compile the project:
   Type 'make'
Example of how to run the project:
   ./oss -n 3 -s 2 -t 4 -i 0.6 -f log.txt

Options:
   -h            show help and exit
   -n proc       total number of workers to launch (default 3)
   -s simul      most workers in the system at once, 1 to 18 (default 2)
   -t time       each worker gets a random total CPU time from 0 up to this many seconds;
                 fractions allowed, must be greater than 0 (default 4)
   -i time       minimum simulated seconds between launches; fractions allowed (default 0.6)
   -f logfile    file that receives oss output (default log.txt)

Run oss from the project directory, since it uses oss.cpp and msgq.txt there to make
its shared memory and message queue keys.
Type 'make clean' to remove the executables, object files, log.txt, and msgq.txt.

Version control:
   git was used throughout development.

Outstanding problems:
   - If the screen output is redirected to a file, worker and oss lines can mix together.
     The log file is not affected.
   - Long runs reach the 10,000-line log limit, so the ending report is only on the screen.
   

Problems encountered:
   None
