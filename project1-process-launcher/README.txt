Process Launcher
================

What it does:
   oss launches a set number of user processes with fork() and exec(), keeping no more
   than a chosen number running at the same time. Each user process loops for a given
   number of iterations, printing its PID and its parent's PID before and after sleeping
   one second. oss waits for children to finish before launching more, so the limit on
   running processes is never passed.

   Concepts: fork, exec, wait, parent and child processes, command-line options (getopt)

------------------------------------------------------------

Name: Nathan Rose
Date Started: 9/3/2026
Environment: (Linux (Opsys), VS Code, bash)

How to compile the project:
This program is run after being compiled by the makefile.
Type 'make' to compile.

Example of how to run the project after 'make':
./oss -n 3 -s 2 -t 6

Type 'make clean' to remove the object and executable files.
