#ifndef STORM_MASTER_HPP
#define STORM_MASTER_HPP

#include <boost/asio.hpp>
#include <string>
#include <map>
#include <vector>
#include <memory>
#include <thread>
#include <mutex>

#include "StormMessage.hpp"
#include "SWIM_server.hpp"  
#include "DFSCommon.hpp"
#include "DFSClient.hpp"

#define STORM_START_FILE "storm_start"

using boost::asio::ip::tcp;

struct Connection {
    tcp::socket data_socket;    // For sending data TO the server
    tcp::socket result_socket;  // For receiving results FROM the server
    bool ack_received = false;
    bool result_end_received = false;
    std::string server_endpoint;

    Connection(boost::asio::io_context& io_context, std::string ep)
        : data_socket(io_context), 
          result_socket(io_context),
          server_endpoint(ep) {}
};

class StormMaster {
public:
    StormMaster(boost::asio::io_context& io_context, unsigned short port, SWIM_server& swimServer);
    ~StormMaster();

    void process_command(const std::string& command);

private:
    boost::asio::io_context& io_context_;
    tcp::acceptor acceptor_;
    boost::asio::posix::stream_descriptor input_stream_;
    boost::asio::streambuf input_buffer_;
    int num_tasks_;

    std::vector<std::pair<Member, int>> member_state_;
    std::mutex member_state__mutex_;
    Member local_member_;

    std::vector<std::shared_ptr<Connection>> stage1_connections_;
    std::mutex stage1_connections_mutex;
    std::vector<std::shared_ptr<Connection>> stage2_connections_;
    std::mutex stage2_connections_mutex;

    long long stage1_tuple_id_;
    std::mutex stage1_tuple_id_mutex_;
    long long stage2_tuple_id_;
    std::mutex stage2_tuple_id_mutex_;
    std::string op1_filename_;  // For stage 1
    std::string op2_filename_;  // For stage 2
    std::string src_file_name_;
    std::string dst_file_name_;

    std::thread result_thread_;

    std::shared_ptr<DFSClient> dfs_client_;

    void memberCallback(const std::vector<Member>& members);
    void joinCallback(const Member& member);
    void failureCallback(const Member& member);
    Member find_available_worker(int stage);

    void init_stream_processing();
    void create_storm_log_file(int stage);
    bool schedule_task(int stage, int index);
    bool connect_to_worker(const Member& member, int stage, int index);
    void send_start_message(std::shared_ptr<Connection> conn, int stage);

    void process_file();
    void send_file_lines(std::ifstream& infile);
    void send_data_end();

    void start_reading_results(std::shared_ptr<Connection> conn);
    void handle_stage2_response(
        tcp::socket& data_socket,
        std::shared_ptr<boost::asio::streambuf> stage2_buffer,
        std::shared_ptr<Connection> conn);
    
    // void read_input();

    std::vector<std::string> stormServers_;
    std::vector<std::shared_ptr<Connection>> connections_;
    std::mutex connections_mutex;

    void select_servers();
    void connect_to_servers();
    void send_start_message();
    void wait_for_acks();
};

#endif  // STORM_MASTER_HPP
