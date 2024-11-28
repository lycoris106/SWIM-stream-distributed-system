#include <iostream>
#include <fstream>
#include <string>
#include <unistd.h>      // For pipe, fork, dup2, execl, close
#include <sys/types.h>   // For pid_t
#include <sys/wait.h>    // For waitpid
#include <cstring>       // For std::string manipulation
#include <cstdio>

void process_file() {
    std::string src_file_name_ = "input2-dfs";
    std::string local_filename = src_file_name_ + ".local";
    
    pid_t pid = fork();
    if (pid == 0) {  // Child process
        const char* envp[] = {
            "PATH=/bin:/usr/bin",
            nullptr
        };
        
        // Execute DFSClient with command line arguments
        execle("./DFSClient", "DFSClient", "get", 
           src_file_name_.c_str(), local_filename.c_str(), 
           nullptr, envp);
        std::cerr << "Failed to execute DFS client" << std::endl;
        exit(1);
    } 
    else if (pid > 0) {  // Parent process
        int status;
        waitpid(pid, &status, 0);
        
        if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
            std::ifstream infile(local_filename);
            if (!infile.is_open()) {
                std::cerr << "Failed to open local file: " << local_filename << std::endl;
                return;
            } else {

            }
            // send_file_lines(infile);
            std::cout << "Success" << std::endl;

            
            infile.close();
            std::remove(local_filename.c_str());
        } else {
            std::cerr << "DFSClient failed with status " << WEXITSTATUS(status) << std::endl;
        }
    } else {
        std::cerr << "Fork failed" << std::endl;
    }
}

int main() {
    process_file();
}