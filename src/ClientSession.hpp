#ifndef CLIENT_SESSION_HPP
#define CLIENT_SESSION_HPP

#include "DFSMessage.hpp"
#include "MessageDispatcher.hpp"
#include "DFSCommon.hpp"
#include "SWIM_server.hpp"
#include <mutex>

#define REPLICA 3
#define QUORUM 2

using boost::asio::ip::tcp;

class ClientSession : public std::enable_shared_from_this<ClientSession> {
public:
    ClientSession(long long id, std::shared_ptr<tcp::socket> socket, Member local_member,
                  std::map<unsigned int, Member>& member_map, std::mutex& map_mutex, 
                  std::unordered_map<std::string, FileInfo>& file_map, std::mutex& file_map_mutex);

    void start();

private:
    long long session_id_;
    std::shared_ptr<tcp::socket> socket_;
    Member local_member_;
    tcp::endpoint client_endpoint_;
    std::string hydfs_file_name_;
    std::map<unsigned int, Member>& member_map_;
    std::mutex& map_mutex_;
    std::unordered_map<std::string, FileInfo>& file_map_;
    std::mutex& file_map_mutex_;
    int shard_id_;
    std::string shard_name_;
    int write_count_;
    std::mutex write_count_mutex_;
    int send_count_;
    std::mutex send_count_mutex_;
    MessageDispatcher dispatcher_;
    bool multi_append_;
    std::string multi_append_file_;
    std::unordered_map<std::shared_ptr<tcp::socket>, std::ifstream> write_file_streams_;
    std::mutex write_file_streams_mutex_;
    std::unordered_map<std::shared_ptr<tcp::socket>, std::string> read_file_paths_;
    std::mutex read_file_paths_mutex_;
    std::string read_endpoints_;
    int curret_read_shard_;
    int current_write_shard_;
    std::ifstream read_file_stream_;
    int read_count_;
    int read_version_;
    std::string latest_file_path_;
    std::mutex read_count_mutex_;
    std::ifstream latest_file_stream_;
    int merge_count_;
    int merge_version_;
    Member merge_master_;
    std::mutex merge_mutex_;
    int merge_master_count_;
    std::mutex merge_master_mutex_;
    std::unordered_map<std::shared_ptr<tcp::socket>, std::ifstream> merge_file_streams_;
    bool recover_write_;
    std::mutex merge_file_streams_mutex_;

    void read_message() ;
    void process_message(const char* data, std::size_t length, std::shared_ptr<tcp::socket> socket);
    std::vector<Member> get_route_members();

    // %%% Message Handler - Write %%%
    void handleClientCreate(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleClientAppend(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleClientWriteChunk(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleClientWriteEnd(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleClientMultiAppend(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerCreate(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerCreateAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerAppend(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerAppendAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerWriteStart(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerWriteStartAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerWriteChunk(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerWriteChunkAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerWriteEnd(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerWriteAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    // %%% Message Handler - Write %%%

    // %%% Message Handler - Read %%%
    void handleClientRead(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    void handleClientReadChunkAck(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    void handleServerRead(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    void handleServerReadAck(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    void handleServerReadStart(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    void handleServerReadChunk(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    void handleServerReadChunkAck(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    void handleServerReadEnd(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    // %%% Message Handler - Read %%%

    // %%% Message Handler - Merge %%%
    void handleClientMerge(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeVersion(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeVersionAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeMaster(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeStart(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeStartAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeChunk(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeChunkAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeEnd(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void handleServerMergeMasterAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    // %%% Message Handler - Merge %%%

    void wait_for_server(std::shared_ptr<tcp::socket> route_socket);

    // %%% Write %%%
    void send_server_create(std::shared_ptr<tcp::socket> route_socket);
    void send_server_create_ack(bool success);
    void send_client_create_ack(bool success);
    void send_server_append(std::shared_ptr<tcp::socket> route_socket);
    void send_server_append_ack(bool success);
    void send_client_append_ack(bool success);
    void send_client_write_chunk_ack();
    void send_server_write_start(std::shared_ptr<tcp::socket> route_socket);
    void send_server_write_start_ack();
    void handle_read_file_chunk_write(std::shared_ptr<tcp::socket> route_socket);
    void send_server_write_chunk(std::shared_ptr<tcp::socket> route_socket, std::vector<char> buffer);
    void send_server_write_chunk_ack();
    void send_server_write_end(std::shared_ptr<tcp::socket> route_socket);
    void handle_server_write_completion();
    void send_server_write_ack();
    void send_client_write_ack();
    void send_client_multi_append_ack();
    // %%% Write %%%

    // %%% Read %%%
    void send_server_read(std::shared_ptr<boost::asio::ip::tcp::socket> route_socket);
    void send_server_read_ack(bool success);
    void send_client_read_ack(bool success);
    void send_server_read_start(std::shared_ptr<boost::asio::ip::tcp::socket> route_socket);
    void handle_read_file_chunk_read();
    void send_server_read_chunk(std::vector<char> buffer);
    void send_server_read_chunk_ack(std::shared_ptr<boost::asio::ip::tcp::socket> route_socket);
    void send_server_read_end();
    void handle_read_file_chunk_client();
    void send_client_read_length(std::shared_ptr<tcp::socket> socket, std::vector<char> buffer);    // prefix length
    void send_client_read_chunk(std::shared_ptr<tcp::socket> socket, std::vector<char> buffer);
    void send_client_read_end(std::shared_ptr<tcp::socket> socket);
    // %%% Read %%%

    // %%% Merge %%%
    void send_server_merge_version(std::shared_ptr<tcp::socket> route_socket);
    void send_server_merge_version_ack(int version);
    void send_server_merge_master(std::shared_ptr<tcp::socket> route_socket);
    void send_server_merge_master_ack();
    void send_server_merge_start(std::shared_ptr<tcp::socket> route_socket);
    void send_server_merge_start_ack();
    void handle_read_file_chunk_merge(std::shared_ptr<tcp::socket> route_socket);
    void send_server_merge_chunk(std::shared_ptr<tcp::socket> route_socket, std::vector<char> buffer);
    void send_server_merge_chunk_ack();
    void send_server_merge_end(std::shared_ptr<tcp::socket> route_socket);
    void send_server_merge_ack();
    void send_client_merge_ack();
    // %%% Merge %%%

    // %%% Recover %%%
    void wait_for_server_sync(std::shared_ptr<tcp::socket> route_socket);

    DFSMessage receiveSerializedMessage(std::shared_ptr<tcp::socket> socket);
    void receiveShard(std::shared_ptr<tcp::socket> socket);
    void writeShardChunk(const DFSMessage& msg);
    void handleRecoverWriteStart(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);

    void handleRecoverStartAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void send_recover_start(const std::string& filename, std::shared_ptr<tcp::socket> route_socket);
    void sendSerializedMessage(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket);
    void sendShard(const std::string& filename, int shard_num, std::shared_ptr<tcp::socket> socket);
public:
    void recoverStartWrite(Member& member, const std::string& filename);
    // %%% Recover %%%
};

#endif // CLIENT_SESSION_HPP