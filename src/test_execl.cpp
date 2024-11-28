#include <iostream>
#include <fstream>
#include <string>
#include <unistd.h>      // For pipe, fork, dup2, execl, close
#include <sys/types.h>   // For pid_t
#include <sys/wait.h>    // For waitpid
#include <cstring>       // For std::string manipulation
#include <cstdio>

void process_file() {
    std::string src_file_name_ = "infile";
    std::string local_filename = src_file_name_ + ".local";
    
    int stdin_pipe[2];   // For sending commands to child
    int stdout_pipe[2];  // For reading child's output
    
    if (pipe(stdin_pipe) == -1 || pipe(stdout_pipe) == -1) {
        std::cerr << "Pipe creation failed" << std::endl;
        return;
    }

    pid_t pid = fork();
    if (pid == 0) {  // Child process
        close(stdin_pipe[1]);   // Close write end of stdin pipe
        close(stdout_pipe[0]);  // Close read end of stdout pipe
        
        // Redirect stdin to read from pipe
        dup2(stdin_pipe[0], STDIN_FILENO);
        close(stdin_pipe[0]);

        // Redirect stdout to write to pipe
        dup2(stdout_pipe[1], STDOUT_FILENO);
        close(stdout_pipe[1]);

        execl("./DFSClient", "DFSClient", nullptr);
        std::cerr << "Failed to execute DFS client" << std::endl;
        exit(1);
    } 
    else if (pid > 0) {  // Parent process
        close(stdin_pipe[0]);   // Close read end of stdin pipe
        close(stdout_pipe[1]);  // Close write end of stdout pipe

        // Write the "get" command to DFSClient's stdin
        std::string dfs_command = "get " + src_file_name_ + " " + local_filename + "\n";
        write(stdin_pipe[1], dfs_command.c_str(), dfs_command.length());

        // Read output from child
        char buffer[1024];
        ssize_t bytes_read;
        while ((bytes_read = read(stdout_pipe[0], buffer, sizeof(buffer)-1)) > 0) {
            buffer[bytes_read] = '\0';
            std::cout << "DFSClient output: " << buffer;
            if (std::string(buffer).find("FETCHDONE") != std::string::npos) {
                break;
            }
        }
        
        // Write exit command
        std::string exit_command = "exit\n";
        write(stdin_pipe[1], exit_command.c_str(), exit_command.length());
        
        close(stdin_pipe[1]);
        close(stdout_pipe[0]);

        // Wait for child to complete
        int status;
        waitpid(pid, &status, 0);
        
        if (true) {
            std::ifstream infile(local_filename);
            if (!infile.is_open()) {
                std::cerr << "Failed to open local file: " << local_filename << std::endl;
                return;
            }

            // send_file_lines(infile);
            std::cout << "Successfully got the file" << std::endl;
            
            infile.close();
            std::remove(local_filename.c_str());
        } else {
            std::cerr << "DFSClient failed with status " << WEXITSTATUS(status) << std::endl;
        }
    } else {
        std::cerr << "Fork failed" << std::endl;
        close(stdin_pipe[0]);
        close(stdin_pipe[1]);
        close(stdout_pipe[0]);
        close(stdout_pipe[1]);
    }
}

int main() {
    process_file();
}