#include <iostream>
#include <boost/asio.hpp>

#define N 10
#define CHUNK_SIZE 512

using boost::asio::ip::tcp;

std::string send(tcp::socket& socket, const std::string& request) {
    boost::asio::write(socket, boost::asio::buffer(request + "\n"));

    // Read the prefix length
    uint32_t length;
    boost::asio::read(socket, boost::asio::buffer(&length, sizeof(length)));

    // Read the response
    length = ntohl(length);
    std::vector<char> buffer(length);
    std::size_t curr_bytes = 0;
    while (curr_bytes < length)
    {
        boost::system::error_code error_code;
        std::size_t to_read = std::min(length - curr_bytes, std::size_t(CHUNK_SIZE));
        std::size_t read_bytes = boost::asio::read(socket, boost::asio::buffer(&buffer[curr_bytes], to_read), error_code);
        if (error_code)
        {
            std::cerr << error_code.message() << std::endl;
            break;
        }

        curr_bytes += read_bytes;
    }

    return std::string(buffer.begin(), buffer.end());
}

int main(int argc, char* argv[]) {
    if (argc < 3)
    {
        std::cerr << "Usage: " << argv[0] << " [PORT] [OPTION]... PATTERNS [FILE]...\n";
        return 1;
    }

    std::string port, option, patterns, file;
    port = argv[1];
    if (argv[2][0] == '-')
        option = argv[2];
    else
    {
        option = "-E";
        patterns = argv[2];
    }
    for (int i = 3; i < argc; i++)
    {
        if (patterns.empty())
            patterns = argv[i];
        else
            file = argv[i];
    }

    try
    {
        boost::asio::io_context io_context;
        tcp::resolver resolver(io_context);

        std::vector<std::string> hosts(N);
        for (int i = 1; i <= N; i++)
        {
            char vm_name[50];
            sprintf(vm_name, "fa24-cs425-53%02d.cs.illinois.edu", i);
            // sprintf(vm_name, "localhost");
            hosts[i - 1] = std::string(vm_name);
        }
        
        for (std::string& host : hosts)
        {
            tcp::socket socket(io_context);
            tcp::resolver::results_type endpoints = resolver.resolve(host, port);
            boost::asio::connect(socket, endpoints);
            if (!socket.is_open())
            {
                std::cerr << "client: failed to connect\n" << std::endl;
                return 2;
            }

            std::string request = std::string("grep") + " " + option + " " + patterns + " " + file;
            std::string response = send(socket, request);
            std::cout << response << std::endl;
        }
    }
    catch(const std::exception& e)
    {
        std::cerr << e.what() << '\n';
    }
    
    return 0;
}