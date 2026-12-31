Deadlock Detection
==================

What it does:
   oss manages 5 resource classes with 5 instances each. Workers randomly request and
   release resources through messages. A request oss can't grant blocks the worker until
   the resource is free. Once every simulated second, oss runs a deadlock detection
   algorithm; if workers are deadlocked, it terminates the deadlocked worker holding the
   most resources and checks again until the deadlock is cleared.

   Concepts: resource allocation, deadlock detection and recovery

------------------------------------------------------------

Name: Nathan Rose
Date: November 3, 2026
Environment: Linux (opsys), C++ with g++. Code written in VS Code and tested in Ubuntu before final testing on opsys.
How to compile the project:
   Type 'make'
Example of how to run the project:
   ./oss -n 3 -s 2 -t 4 -i 0.6 -f log.txt

Options:
   -h            show help and exit
   -n proc       total number of workers to launch (default 3)
   -s simul      most workers in the system at once, 1 to 18 (default 2)
   -t time       each worker stays in the system a random time from 1 second up to this
                 many seconds; fractions allowed, must be at least 1 (default 4)
   -i time       minimum simulated seconds between launches; fractions allowed (default 0.6)
   -f logfile    file that receives oss output (default log.txt)

Notifications and deadlock resolution:
   Workers reply with r+1 to request resource r, -(r+1) to release it, or 0 to terminate.
   A blocked worker gets no reply until its resource is free. Every second, oss runs deadlock
   detection and kills the deadlocked worker holding the most resources, repeating until
   the deadlock is gone.

Version control:
   git was used throughout development.

Outstanding problems:
   none

Problems encountered:
   none
