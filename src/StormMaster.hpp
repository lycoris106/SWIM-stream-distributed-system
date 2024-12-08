#ifndef STORM_MASTER_HPP
#define STORM_MASTER_HPP

#include <boost/asio.hpp>
#include <string>
#include <map>
#include <vector>
#include <deque>
#include <memory>
#include <thread>
#include <mutex>

#include "StormMessage.hpp"
#include "SWIM_server.hpp"  
#include "DFSCommon.hpp"
#include "DFSClient.hpp"

#define STORM_LOG_START_FILE "storm_log_start"
#define STORM_OUT_START_FILE "storm_out_start"
#define BATCH_SIZE 128

using boost::asio::ip::tcp;

struct Connection {
    tcp::socket data_socket;    // For sending data TO the server
    bool ack_received = false;
    bool result_end_received = false;
    std::string server_endpoint;

    Connection(boost::asio::io_context& io_context, std::string ep)
        : data_socket(io_context), 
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

    std::vector<std::string> op_filenames_;
    std::vector<int> op_states_;    // 0: stateless w/o checkpoint, 1: stateful w/o checkpoint, 2: stateless w/ checkpoint, 3: stateful w/ checkpoint
    std::vector<std::string> op_args_;
    std::string src_file_name_;
    std::string dst_file_name_;
    int num_stages_;
    int num_tasks_;

    std::vector<std::pair<Member, std::vector<int>>> member_states_;
    std::mutex member_states_mutex_;
    Member local_member_;

    int preq_tasks_left_;
    std::mutex preq_tasks_left_mutex_;

    std::vector<std::vector<std::shared_ptr<Connection>>> connections_;
    std::mutex connections_mutex_;

    std::ifstream src_file_stream_;
    int num_lines_read_;

    std::vector<std::vector<std::deque<StormMessage>>> buffers_;
    std::vector<std::vector<std::shared_ptr<std::mutex>>> buffers_mutex_;
    std::vector<long long> stage_tuple_ids_;
    std::mutex stage_tuple_ids_mutex_;

    void memberCallback(const std::vector<Member>& members);
    void joinCallback(const Member& member);
    void failureCallback(const Member& member);
    bool find_available_worker(int stage, Member& member);

    void init_stream_processing();
    void async_create_storm_log(int stage);
    void async_create_output_file();
    void async_read_source_file();
    void async_schedule_task(int stage, int task_index);
    void async_send_start_message(int stage, int index, std::shared_ptr<Connection> conn);
    void post_read_local_file_line();
    void async_push_kv_to_buffer(int stage, std::string key, std::string value);
    void async_process_buffer(int stage, int task_index, bool compact);
    void async_wait_result(int stage, int task_index);
};

#endif  // STORM_MASTER_HPP
