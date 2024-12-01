#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <memory>
#include <sys/wait.h>
#include <filesystem>
#include <vector>

#include "StormMessage.hpp"
#include "DFSClient.hpp"

#define STORM_START_FILE "storm_start"

using boost::asio::ip::tcp;

class StormWorker {
public:
    StormWorker(boost::asio::io_context& io_context, int stage1_data_port, int stage2_data_port, int stage1_result_port);
    ~StormWorker();

private:
    boost::asio::io_context& io_context_;
    std::vector<tcp::acceptor> data_acceptors_;
    tcp::acceptor result_acceptor_;

    std::shared_ptr<tcp::socket> stage2_data_socket_;
    std::shared_ptr<tcp::socket> result_socket_;
    std::map<int, std::string> op_filenames_;      // stage -> operation filename
    std::ofstream stage2_output_file_;
    std::string output_filename_;
    std::string stage1_log_filename_;
    std::string stage2_log_filename_;
    
    std::thread stage2_thread;

    std::shared_ptr<DFSClient> dfs_client_;

    void accept_data1();
    void accept_data2();
    void start_stage2_thread();
    void accept_result();
    void read_data(int stage, std::shared_ptr<tcp::socket> conn);
    void handle_message(int stage, std::shared_ptr<tcp::socket> conn, const StormMessage& message);
    void send_ack(std::shared_ptr<tcp::socket> conn);
    void send_result_end();
    void run_op(int stage, const StormMessage& message);
    void send_result_to_master(const std::string& result_line);
    void create_storm_log_file(int stage);
    void append_to_storm_log_file(int stage, int tupleId, const std::vector<std::string>& tuples);
    bool read_storm_log_file(int stage, int tupleId, std::vector<std::string>& tuples);
};