#ifndef DFSCLIENT_HPP
#define DFSCLIENT_HPP

#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <vector>
#include <thread>
#include <chrono>
#include "DFSCommon.hpp"
#include "DFSMessage.hpp"
#include <memory>

#define COORDINATOR_IP "localhost"
//#define COORDINATOR_PORT 4950
#define CACHE_SIZE 3

using boost::asio::ip::tcp;

class DFSClient : public std::enable_shared_from_this<DFSClient> {
public:
    DFSClient(boost::asio::io_context& io_context, const std::string& server_ip, 
              unsigned short server_port, bool interactive_mode);

    // async create file
    void async_create_file(std::string localfilename, std::string HyDFSfilename, std::function<void()> on_finish_callback);
    void async_send_create_message(std::string HyDFSfilename, std::function<void()> on_finish_callback);
    void async_wait_for_create_ack(std::string HyDFSfilename, std::function<void()> on_finish_callback);
    void async_send_chunk_message(std::string HyDFSfilename, std::function<void()> on_finish_callback);
    void async_wait_for_chunk_ack(std::string HyDFSfilename, std::function<void()> on_finish_callback);
    void async_send_end_message(std::function<void()> on_finish_callback);
    void async_wait_for_write_ack(std::function<void()> on_finish_callback);

    // async append file
    void async_append_file(std::string localfilename, std::string HyDFSfilename, std::function<void()> on_finish_callback);
    void async_send_append_message(std::string HyDFSfilename, std::function<void()> on_finish_callback);
    void async_wait_for_append_ack(std::string HyDFSfilename, std::function<void()> on_finish_callback);

    // async read file
    void async_read_file(std::string HyDFSfilename, std::string localfilename, std::function<void()> on_finish_callback);
    void async_send_read_message(std::string HyDFSfilename, std::string localfilename, std::function<void()> on_finish_callback);
    void async_wait_for_read_ack(std::string HyDFSfilename, std::string localfilename, std::function<void()> on_finish_callback);
    void async_read_chunk_message(std::function<void()> on_finish_callback);
    void async_send_read_chunk_ack(std::function<void()> on_finish_callback);

    void create_file(const std::string& localfilename, const std::string& HyDFSfilename);
    void append_file(const std::string& localfilename, const std::string& HyDFSfilename);
    void read_file(const std::string& HyDFSfilename, const std::string& localfilename);
    void read_file_from_replica(const std::string& vm_name, const std::string& HyDFSfilename, const std::string& localfilename);
    void merge_file(const std::string& HyDFSfilename);
    void multi_append_file(const std::string& filename, const std::vector<std::string>& vm_names, const std::vector<std::string>& local_filenames);
    bool execute_command(const std::string& command);

private:
    boost::asio::io_context& io_context_;
    tcp::socket socket_;
    std::string server_ip_;
    unsigned short server_port_;
    std::unordered_map<std::string, std::pair<std::string, std::time_t>> cache_map_;
    std::map<std::time_t, std::string> cache_time_map_;

    std::shared_ptr<std::ifstream> create_file_stream_;
    std::shared_ptr<std::ifstream> append_file_stream_;
    std::shared_ptr<std::ofstream> read_file_stream_;

    void send_create_message(const std::string& file_path);
    void send_append_message(const std::string& file_path);
    bool wait_for_create_ack();
    bool wait_for_append_ack();
    void wait_for_chunk_ack();
    void send_chunk_message(const char* data, std::size_t length);
    void send_end_message();
    void wait_for_write_ack();
    void send_read_message(const std::string& file_path);
    void send_read_from_replicat_message(const std::string& vm_name, const std::string& file_path);
    bool wait_for_read_ack();
    std::vector<char> receive_chunk_message();
    void process_chunk(const std::vector<char>& buffer, std::ofstream& file);
    void send_read_chunk_ack();
    void send_merge_message(const std::string& file_path);
    bool wait_for_merge_ack();
    void send_multi_append_message(tcp::socket& socket, const std::string& filename, const std::string& local_filename);
    void wait_for_multi_append_ack(tcp::socket& socket);
    void read_input();
};

#endif