#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <memory>
#include <sys/wait.h>
#include <filesystem>
#include <vector>

#include "StormMessage.hpp"
#include "DFSClient.hpp"

using boost::asio::ip::tcp;

class StormWorker {
public:
    StormWorker(boost::asio::io_context& io_context, int stage1_data_port, int stage1_result_port, int stage2_data_port, int stage2_result_port);
    ~StormWorker();

private:
    boost::asio::io_context& io_context_;
    std::vector<tcp::acceptor> data_acceptors_;
    std::vector<tcp::acceptor> result_acceptors_;

    std::shared_ptr<tcp::socket> result_socket_[2];
    std::map<int, std::string> op_filenames_;      // stage -> operation filename
    std::map<int, bool> op_states_;                // stage -> state of operation
    std::ofstream stage2_output_file_;
    std::string output_filename_;
    std::string stage1_log_filename_;
    std::string state1_log_filename_;
    std::string stage2_log_filename_;
    std::string state2_log_filename_;

    void accept_data1();
    void accept_data2();
    void accept_result_1();
    void accept_result_2();
    void read_data(int stage, std::shared_ptr<tcp::socket> conn);
    void async_handle_message(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message);
    void async_send_ack(std::shared_ptr<tcp::socket> conn);
    void async_read_storm_log_file(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message);
    void post_check_duplicates(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message);
    void post_run_op(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message);
    void run_op(int stage, StormMessage message, std::vector<std::string>& tuples);
    void async_append_to_storm_log_file(int stage, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples);
    void async_send_result_to_master(int stage, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples);
    void async_wait_for_result_ack(int stage, std::shared_ptr<tcp::socket> conn);
    
    // bool read_storm_log_file(int stage, int tupleId, std::vector<std::string>& tuples);
};