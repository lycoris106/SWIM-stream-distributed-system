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
    StormWorker(boost::asio::io_context& io_context, const int (&stage_data_ports)[NUM_STAGES]);
    ~StormWorker();

private:
    boost::asio::io_context& io_context_;
    std::vector<tcp::acceptor> data_acceptors_;

    std::map<int, std::string> op_filenames_;           // stage -> operation filename
    std::map<int, int> op_states_;                      // stage -> state of operation
    std::map<int, std::string> op_args_;                // stage -> arguments of operation
    std::map<int, std::string> stage_log_filenames_;    // stage -> log filename
    std::map<int, std::string> state_local_filenames_;  // stage -> state local filename

    std::string output_filename_;
    std::ofstream stage2_output_file_;

    void accept_data(int stage);
    void read_data(int stage, std::shared_ptr<tcp::socket> conn);
    void async_handle_message(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message);
    void async_send_start_ack(int stage, std::shared_ptr<tcp::socket> conn);
    void async_read_storm_log_file(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message);
    void post_check_duplicates(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message);
    void post_run_op(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message);
    void run_op(int stage, StormMessage message, std::vector<std::string>& tuples);
    void async_append_to_storm_log_file(int stage, long long tupleId, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples);
    void async_append_to_output(int stage, long long tupleId, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples);
    void async_send_result_to_master(int stage, long long tupleId, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples);
};