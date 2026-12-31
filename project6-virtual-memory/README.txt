Virtual Memory
==============

What it does:
   oss simulates paged memory: 64 frames of 1K each, with every worker getting 32 pages
   of its own address space. Workers send read and write requests for memory addresses.
   A page already in memory is a quick hit; otherwise it's a page fault, and the worker
   waits in a device queue while the page is loaded. When memory is full, oss replaces the
   least recently used (LRU) frame, taking extra time if that frame was written to (dirty).
   oss prints the frame table and each worker's page table as it runs.

   Concepts: paging, page tables, page faults, LRU page replacement, dirty bits

------------------------------------------------------------

Name: Nathan Rose
Date: December 4, 2026
Environment: Linux (opsys), C++ with g++. Code written in VS Code and tested in Ubuntu before final testing on opsys.
How to compile the project:
   Type 'make'
Example of how to run the project:
   ./oss -n 10 -s 5 -t 4 -i 0.2 -f log.txt

Options:
   -h            show help and exit
   -n proc       total number of workers to launch (default 3)
   -s simul      most workers in the system at once, 1 to 18 (default 2)
   -t time       each worker stays in the system a random time from 1 second up to this
                 many seconds; fractions allowed, must be at least 1 (default 4)
   -i time       minimum simulated seconds between launches; fractions allowed (default 0.6)
   -f logfile    file that receives oss output (default log.txt)

Memory requests and page replacement:
   Workers send address+1 to read, -(address+1) to write, or 0 to terminate. A hit adds 100ns.
   A page fault blocks the worker in the device queue for 14ms, plus 14ms if the replaced
   LRU frame is dirty. If every worker is blocked, oss jumps the clock ahead.

Version control:
   git was used throughout development.

Outstanding problems:
   none

Problems encountered:
   none
