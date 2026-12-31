/*  Author: Nathan Rose
    Date Created: 9/3/2026*/
#include <iostream>
#include <unistd.h>
#include <cstdlib>
using namespace std;

int main(int argc, char** argv){

    int iterations = atoi(argv[1]);  // convert the iteration count argument (a string) into an int

    for (int i = 0; i < iterations; i++){   // loop 'iterations' times, printing before/after each sleep
        cout << "USER PID:" << getpid() << " PPID:" << getppid();
        cout << " Iteration:" << i+1 << " before sleeping" << endl;
        sleep(1);   // pause for 1 second
        cout << "USER PID:" << getpid() << " PPID:" << getppid();
        cout << " Iteration:" << i+1 << " after sleeping" << endl;
    }
    return 0;
}