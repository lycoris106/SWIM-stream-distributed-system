#include <boost/asio.hpp>
#include "StormMaster.hpp"
#include "DFSServer.hpp"

void read_input(boost::asio::posix::stream_descriptor& input_stream, 
                boost::asio::streambuf& input_buffer,
                DFSServer* dfs_server, 
                StormMaster* storm_master) {
    boost::asio::async_read_until(input_stream, input_buffer, '\n',
        [&input_stream, &input_buffer, dfs_server, storm_master]
        (const boost::system::error_code& ec, std::size_t length) {
            (void)length;
            if (!ec) {
                std::istream is(&input_buffer);
                std::string line;
                std::getline(is, line);
                
                // Parse first word to determine command type
                std::istringstream iss(line);
                std::string first_word;
                iss >> first_word;

                // DFS commands
                if (first_word == "join" || first_word == "list_self" || 
                    first_word == "list_mem" || first_word == "list_suspected" ||
                    first_word == "enable_sus" || first_word == "disable_sus" || 
                    first_word == "status_sus" || first_word == "leave" ||
                    first_word == "ls" || first_word == "store") {
                    if (dfs_server) {
                        dfs_server->process_command(line);
                    }
                }
                // Storm commands 
                else if (first_word == "storm") {
                    if (storm_master) {
                        storm_master->process_command(line);
                    }
                }
                else {
                    std::cout << "Unknown command type: " << first_word << std::endl;
                }

                // Continue reading
                read_input(input_stream, input_buffer, dfs_server, storm_master);
            }
        });
}

int main(int argc, char* argv[]) {
    try {
        boost::asio::io_context io_context;
        boost::asio::posix::stream_descriptor input_stream(io_context, ::dup(STDIN_FILENO));
        boost::asio::streambuf input_buffer;

        // Create work guard to keep io_context running
        auto work_guard = boost::asio::make_work_guard(io_context);

        if (argc > 1 && std::string(argv[1]) == "DFSServer") {
            // Only run DFS Server
            std::cout << "Running only DFSServer..." << std::endl;
            SWIM_server swim_server(io_context, DFS_PORT);
            DFSServer dfs_server(io_context, DFS_PORT, swim_server);
            read_input(input_stream, input_buffer, &dfs_server, nullptr);
            io_context.run();
        } 
        else if (argc > 1 && std::string(argv[1]) == "StormMaster") {
            // Only run Storm Master
            std::cout << "Running only StormMaster..." << std::endl;
            SWIM_server swim_server(io_context, DFS_PORT);
            StormMaster storm_master(io_context, MASTER_PORT, swim_server);
            read_input(input_stream, input_buffer, nullptr, &storm_master);
            io_context.run();
        } 
        else {
            // Run both with separate ports
            std::cout << "Running both DFSServer and StormMaster..." << std::endl;
            SWIM_server swim_server(io_context, DFS_PORT);
            DFSServer dfs_server(io_context, DFS_PORT, swim_server);  // Use DFS_PORT
            StormMaster storm_master(io_context, MASTER_PORT, swim_server);  // Use MASTER_PORT
            read_input(input_stream, input_buffer, &dfs_server, &storm_master);
            io_context.run();
        }

    } catch (std::exception& e) {
        std::cerr << "Service Manager error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}