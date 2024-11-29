#include <iostream>
#include <fstream>
#include <string>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <cstring>
#include <cstdio>

#include <system_error>
#include <boost/process.hpp>

void process_file() {
    namespace bp = boost::process;

    std::string src_filename = "in2.dfs";
    std::string local_filename = "in2.local";

    // Helper function to run a command in interactive mode
    auto run_command_interactive = [](const std::string& command) {
        // Set up a pipe to send commands through stdin to the DFSClient
        bp::ipstream out_stream;
        bp::opstream in_stream;
        
        // Launch the DFSClient in interactive mode
        bp::child c("./DFSClient", bp::std_in < in_stream, bp::std_out > out_stream, bp::std_err > stderr, bp::env["TERM"] = "xterm");

        // Send the command to the interactive client through stdin
        in_stream << command << std::endl;

        // Flush the input stream to make sure the command is sent
        in_stream.flush();
        
        // Wait for the process to finish and read output
        std::string line;
        while (c.running() && std::getline(out_stream, line)) {
            std::cout << "Client output: " << line << std::endl;

            // Check if the line contains the substring "DONE"
            if (line.find("DONE") != std::string::npos) {
                std::cout << "Found 'DONE', exiting loop." << std::endl;
                break;  // Exit the loop if "DONE" is found
            }
        }

        // Send the "exit" command to terminate the interactive session
        in_stream << "exit" << std::endl;
        in_stream.flush();

        // Wait for the process to exit
        std::cout << "Waiting for child" << std::endl;
        c.wait();
        return c.exit_code() == 0;
    };

    // Test create-1
    std::string command = "create input2.txt " + src_filename;
    if (run_command_interactive(command)) {
        std::cout << "Success create-1" << std::endl;
    } else {
        std::cerr << "DFSClient failed: create-1" << std::endl;
    }

    // Test create-2
    command = "create input2.txt " + src_filename + '2';
    if (run_command_interactive(command)) {
        std::cout << "Success create-2" << std::endl;
    } else {
        std::cerr << "DFSClient failed: create-2" << std::endl;
    }

    // Test getting
    command = "get " + src_filename + " " + local_filename;
    if (run_command_interactive(command)) {
        std::ifstream infile(local_filename);
        if (!infile.is_open()) {
            std::cerr << "Failed to open local file: " << local_filename << std::endl;
        } else {
            std::cout << "Success get" << std::endl;
            infile.close();
            std::remove(local_filename.c_str());
        }
    } else {
        std::cerr << "DFSClient failed: get" << std::endl;
    }
}
// void process_file() {
//     namespace bp = boost::process;

//     std::string src_filename = "in2.dfs";
//     std::string local_filename = "in2.local";

//     // Helper function to run a command
//     auto run_command = [](const std::string& command) {
//         int exit_code = bp::system(command, bp::std_out > stdout, bp::std_err > stderr);
//         return exit_code == 0;
//     };

//     // Test create-1
//     std::string command = "./DFSClient create input2.txt " + src_filename;
//     if (run_command(command)) {
//         std::cout << "Success create-1" << std::endl;
//     } else {
//         std::cerr << "DFSClient failed: create-1" << std::endl;
//     }

//     // Test create-2
//     command = "./DFSClient create input2.txt " + src_filename + '2';
//     if (run_command(command)) {
//         std::cout << "Success create-2" << std::endl;
//     } else {
//         std::cerr << "DFSClient failed: create-2" << std::endl;
//     }

//     // Test getting
//     command = "./DFSClient get " + src_filename + " " + local_filename;
//     if (run_command(command)) {
//         std::ifstream infile(local_filename);
//         if (!infile.is_open()) {
//             std::cerr << "Failed to open local file: " << local_filename << std::endl;
//         } else {
//             std::cout << "Success get" << std::endl;

//             infile.close();
//             std::remove(local_filename.c_str());
//         }
//     } else {
//         std::cerr << "DFSClient failed: get" << std::endl;
//     }
// }



// void process_file() {
//     // Test create-1
//     std::string src_filename = "in2.dfs";
//     std::string local_filename = "in2.local";

//     std::string command = "./DFSClient create input2.txt " + src_filename;
//     int ret = system(command.c_str());

//     if (WIFEXITED(ret) && WEXITSTATUS(ret) == 0) {
//         std::cout << "Success create-2" << std::endl;
//     } else {
//         std::cerr << "DFSClient failed with status " << WEXITSTATUS(ret) << std::endl;
//     }

//     // Test create-2
//     command = "./DFSClient create input2.txt " + src_filename + '2';
//     ret = system(command.c_str());

//     if (WIFEXITED(ret) && WEXITSTATUS(ret) == 0) {
//         std::cout << "Success create-2" << std::endl;
//     } else {
//         std::cerr << "DFSClient failed with status " << WEXITSTATUS(ret) << std::endl;
//     }



//     // Test getting
//     command = "./DFSClient get "+ src_filename + " " + local_filename;

//     int ret2 = system(command.c_str());

//     if (WIFEXITED(ret2) && WEXITSTATUS(ret2) == 0) {
//         std::ifstream infile(local_filename);
//         if (!infile.is_open()) {
//             std::cerr << "Failed to open local file: " << local_filename << std::endl;
//             return;
//         } else {
//             // send_file_lines(infile);
//             std::cout << "Success get" << std::endl;

//             infile.close();
//             std::remove(local_filename.c_str());
//         }
//     } else {
//         std::cerr << "DFSClient2 failed with status " << WEXITSTATUS(ret) << std::endl;
//     }

// }

int main() {
    process_file();
    return 0;
}