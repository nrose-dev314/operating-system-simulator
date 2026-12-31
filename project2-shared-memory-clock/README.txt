Shared Memory Clock
===================

What it does:
   oss creates a simulated system clock (seconds and nanoseconds) in shared memory and
   advances it as it runs. It launches worker processes at set intervals, up to a limit
   running at once, and tracks each one in a process table (PID and start time). Each
   worker reads the shared clock and runs until its assigned amount of simulated time has
   passed, then exits. oss cleans up shared memory and kills any workers if the program
   runs over 60 real seconds or the user presses Ctrl-C.

   Concepts: shared memory (shmget/shmat), process control blocks, signal handling

------------------------------------------------------------

Name: Nathan Rose
Date Started: 9/26/2026
Environment: Linux (Opsys), VS Code, bash

Version control: git was used throughout development.

How to compile the project:
This program is run after being compiled by the makefile.
Type 'make' to compile.

Example of how to run the project after 'make':
./oss -n 5 -s 3 -t 4.5 -i 0.2

Type 'make clean' to remove the object and executable files.

Known issues: clock drift between a worker's recorded start time
and its own observed clock value, due to the busy-loop running
unthrottled. I adjusted the clock increments to adjust it a bit.
