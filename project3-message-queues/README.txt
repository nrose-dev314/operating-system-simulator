Message Queues
==============

What it does:
   Builds on Project 2 by adding a message queue between oss and its workers. oss takes
   turns with the workers: it sends one running worker a message, waits for that worker's
   reply, and moves on to the next. Each worker checks the shared clock when it gets a
   message and replies with whether it's still running or done. All oss output also goes
   to a log file.

   Concepts: System V message queues (msgsnd/msgrcv), interprocess communication, logging

------------------------------------------------------------

Name: Nathan Rose
Date: October 7, 2026
Environment: Linux (opsys), C++ with g++. Code written in VS Code and tested in Ubuntu (WSL2) before final testing on opsys.
How to compile the project:
   Type 'make'
Example of how to run the project:
   ./oss -n 3 -s 2 -t 4 -i 0.6 -f log.txt

Options:
   -h            show help and exit
   -n proc       total number of workers to launch (default 3)
   -s simul      most workers running at once, 1 to 20 (default 2)
   -t time       each worker runs a random time from 1 second up to this many seconds;
                 fractions allowed, must be at least 1 (default 4)
   -i time       minimum simulated seconds between launches; fractions allowed (default 0.6)
   -f logfile    file that receives oss output (default log.txt)

Run oss from the project directory, since it uses oss.cpp and msgq.txt there to make
its shared memory and message queue keys.
Type 'make clean' to remove the executables, object files, log.txt, and msgq.txt.

Version control:
   git was used throughout development.

Outstanding problems:
   Worker startup lines can occasionally mix with other output on the screen.
   The log file is not affected.

Problems encountered:
   None
