#ifndef STORM_MASTER_HPP
#define STORM_MASTER_HPP

#include <boost/asio.hpp>
#include <string>
#include <map>
#include <vector>
#include <queue>
#include <memory>
#include <thread>
#include <mutex>

#include "StormMessage.hpp"
#include "SWIM_server.hpp"  
#include "DFSCommon.hpp"
#include "DFSClient.hpp"

#define STORM_START_FILE "storm_start"
#define STATE_START_FILE "state_start"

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

    int preq_tasks_left_;
    std::mutex preq_tasks_left_mutex_;
    std::vector<std::shared_ptr<Connection>> stage1_connections_;
    std::mutex stage1_connections_mutex;
    std::vector<std::shared_ptr<Connection>> stage2_connections_;
    std::mutex stage2_connections_mutex;

    std::ifstream src_file_stream_;
    int num_lines_read_;

    long long stage1_tuple_id_;
    std::mutex stage1_tuple_id_mutex_;
    long long stage2_tuple_id_;
    std::mutex stage2_tuple_id_mutex_;
    std::string op1_filename_;  // For stage 1
    bool state1_;
    std::string op2_filename_;  // For stage 2
    bool state2_;
    std::string src_file_name_;
    std::string dst_file_name_;

    void memberCallback(const std::vector<Member>& members);
    void joinCallback(const Member& member);
    void failureCallback(const Member& member);
    Member find_available_worker(int stage);

    void init_stream_processing();
    void async_create_storm_log(int stage);
    void async_create_state_log(int stage);
    void async_read_source_file();
    void async_schedule_task(int stage, int index);
    void async_send_start_message(std::shared_ptr<Connection> conn, int stage, int index);
    void post_read_local_file_line();
    void async_send_file_line(std::pair<std::string, std::string> tuple);
    void async_read_result(std::shared_ptr<Connection> conn, int stage);
    void async_send_stage2_tuples(std::shared_ptr<Connection> stage1_conn, std::shared_ptr<std::queue<std::pair<std::string, std::string>>> tuples);
    void async_wait_for_stage2_ack(std::shared_ptr<Connection> conn, std::shared_ptr<Connection> stage1_conn, std::shared_ptr<std::queue<std::pair<std::string, std::string>>> tuples);

    // std::shared_ptr<DFSClient> dfs_client_;
    // std::mutex dfs_client_mutex_;
    // void create_storm_log(int stage);
    // void post_create_storm_log(int stage);
    // void read_source_file();
    // void post_read_source_file();
};

#endif  // STORM_MASTER_HPP
