/*  Author: Nathan Rose
    Date Created: 9/3/2026*/
#include <iostream>
#include <unistd.h>
#include <cstdlib>
#include <sys/wait.h>
#include <string>

using namespace std;

int main(int argc, char** argv){
    int opt;
    int n = 1; //default values
    int s = 1;
    int t = 1;
    int total = 0; //tracks how many children have been launched so far
    int numRunning = 0;  // tracks how many children are currently running

    while ((opt = getopt(argc, argv, "hn:s:t:")) != -1) {   //colon(:) means it requires a value
        switch (opt) {
            case 'h':   // help flag
                cout << "Proper framework example: oss -n 3 -s 2 -t 1" << endl;
                exit(0);

            case 'n':   // number of processes total
                n = atoi(optarg);
                break;

            case 's':   // max number running simultaneously
                s = atoi(optarg);
                break;

            case 't':   // number of iterations done by each user
                t = atoi(optarg);
                break;

            default:
                cout << "ERROR: please check your command framework and try again." << endl;
                cout << "Proper framework example: oss -n 3 -s 2 -t 1" << endl;
                // getopt saw something not in "hn:s:t:"
                exit(1);
        }
    }

    while (numRunning < s && total < n) {
        pid_t childPid = fork();

        if (childPid == 0) {   // only runs in the child, turns the child into ./user
            string kiddo = "./user";
            string tStr = to_string(t);
            execlp(kiddo.c_str(), kiddo.c_str(), tStr.c_str(), (char *)0);
            // only executes if execlp itself failed to launch
            fprintf(stderr,"Exec failed, terminating\n");
            exit(1);
        }

        else {   // only runs in the parent
            cout << "OSS: launching child with PID " << childPid << ", total launched: ";
            cout << total + 1 << endl;
            numRunning++;
            total++;
        }
    }

    // once s children are running, wait for one to finish, then launch a replacement
    while (total < n) {
        wait(0);
        pid_t childPid = fork();

        if (childPid == 0) {   //only runs in the child, turns the child into ./user
            string kiddo = "./user";
            string tStr = to_string(t);
            execlp(kiddo.c_str(), kiddo.c_str(), tStr.c_str(), (char *)0);
            //only executes if execlp itself failed to launch
            fprintf(stderr,"Exec failed, terminating\n");
            exit(1);
        } 
        //this only runs in the parent, and waits for its child before continuing
        else {       
            cout << "OSS: launching child with PID " << childPid << ", total launched: ";
            cout << total + 1 << endl;
            total++;
            }
        }

    // wait for all remaining running children to finish before printing summary
    while (numRunning > 0) {
        wait(0);
        numRunning--;
    }
    cout << "Summary: " << total << " child processes were launched and have completed." << endl;
    return 0;
}