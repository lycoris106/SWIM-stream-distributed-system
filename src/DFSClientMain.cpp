
#include "DFSClient.cpp"

int main(int argc, char* argv[]) {
    
    try {
        std::cout << "DFSClient starting. PID: " << getpid() 
                  << " Parent PID: " << getppid() << std::endl;
        boost::asio::io_context io_context;
        // auto work_guard = boost::asio::make_work_guard(io_context);
        bool interactive_mode = (argc == 1); // No args = interactive mode
        
        DFSClient client(io_context, COORDINATOR_IP, DFS_PORT, interactive_mode);
        
        // If not interactive, execute the command from args
        if (!interactive_mode && argc >= 2) {
            // Reconstruct command from arguments        
            std::string command;
            for (int i = 1; i < argc; i++) {
                command += argv[i];
                if (i < argc - 1) command += " ";
            }
            std::cout << "Non interactive mode, command: " << command << std::endl; 
            client.execute_command(command);

            // io_context.stop();
        }

        io_context.run();
        
    } catch (std::exception& e) {
        std::cerr << e.what() << std::endl;
        return 1;
    }
    return 0;
}