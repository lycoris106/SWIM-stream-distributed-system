#include <boost/serialization/string.hpp>
#include <boost/serialization/serialization.hpp>
#include <boost/asio.hpp>
#include <boost/archive/text_oarchive.hpp>
#include <boost/archive/text_iarchive.hpp>
#include <boost/asio/steady_timer.hpp>
#include <sstream>
#include <iostream>
#include <array>
#include <chrono>
#include <mutex>
#include <deque>
#include <unordered_set>
#include <boost/serialization/split_free.hpp>
#include <boost/serialization/vector.hpp>
#include <unordered_set>

#define LISTEN_PORT 4950
#define PING_INTERVAL 5s
#define PING_TIMEOUT 4900ms
#define PING_ROUNDS 5
#define INTRODUCER "fa24-cs425-5301.cs.illinois.edu"

using boost::asio::ip::udp;
using namespace std::chrono_literals;

// Define the types of messages that can be sent or received
enum MessageType {
    PING,   // Used to manage ping operations
    ACK,    // Acknowledgments for received pings
    JOIN,   // Joining the group
    LEAVE,  // Leaving the group
    MEMBER,  // Member list
    PING_FAILURE,  // Ping failure
    PING_JOIN,  // Ping join
    PING_LEAVE  // Ping leave
};

// The Message struct encapsulates all data for messages sent between the client and server
struct Message {
    std::string content;  // Main message content
    int id;               // Unique identifier for each message
    MessageType type;     // Type of message

    // Default constructor for serialization
    Message() : content(""), id(0), type(PING) {}

    // Constructor for creating a message with content, id, and type
    Message(std::string c, int i, MessageType t) : content(c), id(i), type(t) {}

    // Serialize function to support Boost.Serialization of this object
    template<class Archive>
    void serialize(Archive & ar, const unsigned int version) {
        (void)version;
        ar & content;
        ar & id;
        ar & type;
    }
};

struct Member {
    udp::endpoint endpoint;
    std::time_t timestamp;

    Member() = default;

    Member(const udp::endpoint& ep, std::time_t ts)
        : endpoint(ep), timestamp(ts) {}

    bool operator==(const Member& other) const {
        return endpoint == other.endpoint && timestamp == other.timestamp;
    }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int) {
        ar & endpoint;
        ar & timestamp;
    }
};

struct MessageHash {
    size_t operator()(const Message& msg) const {
        std::hash<std::string> hasher;
        // return hasher(msg.content) ^ (hasher(std::to_string(msg.id)) << 1) ^ (hasher(std::to_string(msg.type)) << 2);
        return hasher(msg.content) ^ (hasher(std::to_string(msg.type)) << 1);
    }
};

struct MessageEqual {
    bool operator()(const Message& lhs, const Message& rhs) const {
        // return lhs.id == rhs.id && lhs.type == rhs.type && lhs.content == rhs.content;
        return lhs.content == rhs.content && lhs.type == rhs.type;
    }
};

struct QueuedMessage {
    Message message;
    int rounds_remaining;

    QueuedMessage(const Message& msg, int rounds=PING_ROUNDS)
        : message(msg), rounds_remaining(rounds) {}
};

namespace boost {
    namespace serialization {

        template<class Archive>
        void save(Archive& ar, const udp::endpoint& ep, const unsigned int) {
            std::string address = ep.address().to_string();
            unsigned short port = ep.port();
            ar & address;
            ar & port;
        }

        template<class Archive>
        void load(Archive& ar, udp::endpoint& ep, const unsigned int) {
            std::string address;
            unsigned short port;
            ar & address;
            ar & port;
            ep = udp::endpoint(boost::asio::ip::make_address(address), port);
        }

        template<class Archive>
        void serialize(Archive& ar, udp::endpoint& ep, const unsigned int version) {
            boost::serialization::split_free(ar, ep, version);
        }

    } // namespace serialization
} // namespace boost

class SWIM_server {
public:
    SWIM_server(boost::asio::io_context& io_context, short port, udp::endpoint local_endpoint, udp::endpoint introducer_endpoint)
        : socket_(io_context, udp::endpoint(udp::v4(), port)),
        local_endpoint(local_endpoint),
        introducer_endpoint(introducer_endpoint),
        ping_timer_(io_context), 
        ping_timeout_timer_(io_context), 
        ping_id_(0), 
        input_stream_(io_context, ::dup(STDIN_FILENO)) {
        member_list.push_back(Member(local_endpoint, std::time(nullptr)));

        read_input();
        start_receive();
        schedule_ping();
    }

private:
    udp::socket socket_;
    udp::endpoint local_endpoint;
    udp::endpoint introducer_endpoint;
    boost::asio::steady_timer ping_timer_;
    boost::asio::steady_timer ping_timeout_timer_;
    unsigned int ping_id_;
    std::mutex memberlist_mutex;
    std::array<char, 1024> recv_buffer_;
    std::vector<Member> member_list;
    int member_id;
    boost::asio::posix::stream_descriptor input_stream_;
    boost::asio::streambuf input_buffer_;
    std::deque<QueuedMessage> message_queue;
    // std::unordered_set<Message, MessageHash, MessageEqual> message_set;
    std::mutex message_queue_mutex;

    void start_receive() {
        std::shared_ptr<udp::endpoint> remote_endpoint = std::make_shared<udp::endpoint>();
        socket_.async_receive_from(
            boost::asio::buffer(recv_buffer_), *remote_endpoint,
            [this, remote_endpoint](boost::system::error_code ec, std::size_t bytes_recvd) {
                if (!ec && bytes_recvd > 0) {
                    std::istringstream is(std::string(recv_buffer_.data(), bytes_recvd));
                    boost::archive::text_iarchive ia(is);
                    Message msg;
                    ia >> msg;
                    std::cout << "Received: " << msg.content << ", ID: " << msg.id << std::endl;
                    process_message(msg, *remote_endpoint);
                }
                start_receive();
            });
    }

    void process_message(const Message& msg, udp::endpoint remote_endpoint) {
        if (msg.type == PING) {
            std::cout << "Received Ping with ID: " << msg.id << std::endl;
            // Send an ACK back to the sender
            Message ack("ACK", msg.id, ACK);
            std::ostringstream os;
            boost::archive::text_oarchive oa(os);
            oa << ack;
            auto buf = os.str();
            socket_.async_send_to(
                boost::asio::buffer(buf.data(), buf.size()), remote_endpoint,
                [this](boost::system::error_code /*ec*/, std::size_t /*bytes_sent*/) {});
        }
        else if (msg.type == ACK) {
            if (msg.id == ping_id_) {
                std::cout << "ACK received for Ping ID " << msg.id << " from " << remote_endpoint <<  "." << std::endl;
                // Cancel the ping timeout timer as the ACK was received in time
                ping_timeout_timer_.cancel();
            }
        }
        else if (msg.type == JOIN) {
            std::cout << "Received JOIN message from " << remote_endpoint << std::endl;
            std::lock_guard<std::mutex> lock(memberlist_mutex);
            Member joined_member(remote_endpoint, std::time(nullptr));
            member_list.push_back(joined_member);

            Message member_list_msg("", 0, MEMBER);
            std::ostringstream os;
            boost::archive::text_oarchive oa(os);
            oa << member_list;  // Serialize the vector directly
            member_list_msg.content = os.str();

            std::ostringstream os2;
            boost::archive::text_oarchive oa2(os2);
            oa2 << member_list_msg;
            auto buf = os2.str();
            std::cout << "Sending MEMBER message to " << buf << std::endl;
            socket_.async_send_to(
                boost::asio::buffer(buf.data(), buf.size()), remote_endpoint,
                [this](boost::system::error_code, std::size_t) {});

            // Append PING_JOIN message to the queue
            {
                std::lock_guard<std::mutex> lock(message_queue_mutex);
                Message join_msg("", 0, PING_JOIN);
                std::ostringstream os;
                boost::archive::text_oarchive oa(os);
                oa << joined_member;
                join_msg.content = os.str();

                QueuedMessage qm(join_msg);
                message_queue.push_back(qm);
            }
        }
        // else if (msg.type == LEAVE) {
        //     std::cout << "Received LEAVE message from " << remote_endpoint << std::endl;
        //     std::lock_guard<std::mutex> lock(memberlist_mutex);
        //     member_list.erase(std::remove(member_list.begin(), member_list.end(), remote_endpoint), member_list.end());
        // }
        else if (msg.type == MEMBER) {
            std::cout << "Received MEMBER message from " << remote_endpoint << std::endl;
            std::lock_guard<std::mutex> lock(memberlist_mutex);
            std::istringstream is(msg.content);
            boost::archive::text_iarchive ia(is);
            std::vector<Member> new_member_list;
            ia >> new_member_list;  // Deserialize the vector directly

            // Update the local member list
            member_list = new_member_list;
            for (const auto& member : member_list) {
                std::cout << "Current member: " << 
                member.endpoint.address().to_string() << ":" << member.endpoint.port() << " (" << member.timestamp << ")" << std::endl;
            }
        }
        // else if (msg.type == PING_LEAVE) {
        //     std::cout << "Received PING_LEAVE message from " << remote_endpoint << std::endl;
        //     std::lock_guard<std::mutex> lock(memberlist_mutex);
        //     member_list.erase(std::remove(member_list.begin(), member_list.end(), remote_endpoint), member_list.end());
        // }
        else if (msg.type == PING_FAILURE) {
            // if (message_set.find(msg) != message_set.end()) {
            //     std::cout << "Received duplicate PING_FAILURE message from " << remote_endpoint << std::endl;
            //     Message ack("ACK", msg.id, ACK);
            //     std::ostringstream os;
            //     boost::archive::text_oarchive oa(os);
            //     oa << ack;
            //     auto buf = os.str();
            //     socket_.async_send_to(
            //     boost::asio::buffer(buf.data(), buf.size()), remote_endpoint,
            //     [this](boost::system::error_code /*ec*/, std::size_t /*bytes_sent*/) {});
            //     return;
            // }

            std::cout << "Received PING_FAILURE message from " << remote_endpoint << std::endl;
            Member failed_member;
            std::istringstream is(msg.content);
            boost::archive::text_iarchive ia(is);
            ia >> failed_member;
            std::cout << "Failed member: " << failed_member.endpoint << std::endl;

            std::lock_guard<std::mutex> memberlist_lock(memberlist_mutex);
            auto original_size = member_list.size();
            member_list.erase(std::remove(member_list.begin(), member_list.end(), failed_member), member_list.end());
            auto new_size = member_list.size();

            if (original_size != new_size) {
                std::cout << "Removed failed endpoint from member list." << std::endl;

                QueuedMessage qm(msg);
                message_queue.push_back(qm);
            }

            Message ack("ACK", msg.id, ACK);
            std::ostringstream os;
            boost::archive::text_oarchive oa(os);
            oa << ack;
            auto buf = os.str();
            socket_.async_send_to(
                boost::asio::buffer(buf.data(), buf.size()), remote_endpoint,
                [this](boost::system::error_code, std::size_t) {});
        }
        else if (msg.type == PING_JOIN) {
            std::cout << "Received PING_JOIN message from " << remote_endpoint << std::endl;
            Member joined_member;
            std::istringstream is(msg.content);
            boost::archive::text_iarchive ia(is);
            ia >> joined_member;
            std::cout << "Joined endpoint: " << joined_member.endpoint << std::endl;

            std::lock_guard<std::mutex> memberlist_lock(memberlist_mutex);
            // Check if the endpoint is already in the member list
            if (std::find(member_list.begin(), member_list.end(), joined_member) == member_list.end()) {
                member_list.push_back(joined_member);
                std::cout << "Added joined endpoint to member list." << std::endl;

                QueuedMessage qm(msg);
                message_queue.push_back(qm);
            }

            Message ack("ACK", msg.id, ACK);
            std::ostringstream os;
            boost::archive::text_oarchive oa(os);
            oa << ack;
            auto buf = os.str();
            socket_.async_send_to(
                boost::asio::buffer(buf.data(), buf.size()), remote_endpoint,
                [this](boost::system::error_code, std::size_t) {});
        }
    }

    void schedule_ping() {
        ping_timer_.expires_after(PING_INTERVAL);
        ping_timer_.async_wait([this](const boost::system::error_code& ec) {
            if (!ec) {
                send_ping();
                schedule_ping();
            }
        });
    }

    void send_ping() {
        if (member_list.empty() || member_list.size() == 1)
            return;
        
        std::lock_guard<std::mutex> lock(memberlist_mutex);
        member_id = (member_id + 1) % member_list.size();
        if (member_id == 0) {
            std::srand(unsigned(std::time(0)));
            std::random_shuffle(member_list.begin(), member_list.end());
        }
        if (member_list[member_id].endpoint == local_endpoint) {
            member_id = (member_id + 1) % member_list.size();
        }
        if (ping_id_ == INT_MAX) {
            ping_id_ = 0;
        }
        Message ping("Ping", ++ping_id_, PING);
        if (message_queue.size() > 0) {
            QueuedMessage& qm = message_queue.front();
            if (qm.rounds_remaining-- == 0) {
                // message_set.erase(qm.message);
                std::cout << "Removed message from queue: " << qm.message.content << std::endl;
                message_queue.pop_front();
            }
            else {
                ping = qm.message;
                ping.id = ping_id_;
                std::cout << "Sending queued message: " << ping.content << std::endl;
            }
        }
        std::ostringstream os;
        boost::archive::text_oarchive oa(os);
        oa << ping;
        auto buf = os.str();
        socket_.async_send_to(
            boost::asio::buffer(buf.data(), buf.size()), member_list[member_id].endpoint,
            [this](boost::system::error_code, std::size_t) {
                start_ping_timeout(member_list[member_id]);  // Start the timeout timer after sending the ping
            });
        std::cout << "Ping sent with ID: " << ping_id_ << " to " << member_list[member_id].endpoint << std::endl;
    }

    void start_ping_timeout(Member member) {
        ping_timeout_timer_.expires_after(PING_TIMEOUT);  // Set the timeout for ACK to 5 seconds
        ping_timeout_timer_.async_wait([this, member](const boost::system::error_code& ec) {
            if (!ec) {
                std::cout << "Timeout occurred for Ping ID " << ping_id_ << "; no ACK received." << std::endl;
                // Remove from the member list if no ACK is received in time
                member_list.erase(std::remove(member_list.begin(), member_list.end(), member), member_list.end());

                Message failure_msg("", 0, PING_FAILURE);
                std::ostringstream os;
                boost::archive::text_oarchive oa(os);
                oa << member;
                failure_msg.content = os.str();
                
                QueuedMessage qm(failure_msg);
                message_queue.push_back(qm);
                // message_set.insert(failure_msg);
            }
        });
    }

    void read_input() {
        boost::asio::async_read_until(input_stream_, input_buffer_, '\n',
            [this](const boost::system::error_code& ec, std::size_t length) {
                (void)length;
                if (!ec) {
                    std::istream is(&input_buffer_);
                    std::string line;
                    std::getline(is, line);
                    if (line == "JOIN") {
                        send_join();
                    }
                    else if (line == "PRINT") {
                        std::lock_guard<std::mutex> lock(memberlist_mutex);
                        for (const auto& member : member_list) {
                            std::cout << "Member: " << 
                            member.endpoint.address().to_string() << ":" << member.endpoint.port() << " (" << member.timestamp << ")" << std::endl;
                        }
                    }
                    else if (line == "LEAVE") {
                        // send_leave();
                    }
                    // Schedule the next read operation
                    read_input();
                } else {
                    std::cerr << "Input read failed: " << ec.message() << std::endl;
                }
            });
    }

    void send_join() {
        Message join("Join", 0, JOIN);
        std::ostringstream os;
        boost::archive::text_oarchive oa(os);
        oa << join;
        auto buf = os.str();
        socket_.async_send_to(
            boost::asio::buffer(buf.data(), buf.size()), introducer_endpoint,
            [this](boost::system::error_code, std::size_t) {});
    }

    // void send_leave() {
    //     Message leave("Leave", 0, LEAVE);
    //     std::ostringstream os;
    //     boost::archive::text_oarchive oa(os);
    //     oa << leave;
    //     auto buf = os.str();
    //     remote_endpoint_ = *resolver.resolve(udp::v4(), "localhost", "9000").begin();
    //     socket_.async_send_to(
    //         boost::asio::buffer(buf.data(), buf.size()), remote_endpoint_,
    //         [this](boost::system::error_code /*ec*/, std::size_t /*bytes_sent*/) {});
    // }
};

int main() {
    try {
        boost::asio::io_context io_context;

        // Create a dummy socket
        boost::asio::ip::udp::socket socket(io_context);

        // Resolve the external address (Google's public DNS server)
        boost::asio::ip::udp::resolver resolver(io_context);
        boost::asio::ip::udp::resolver::query query(boost::asio::ip::udp::v4(), "8.8.8.8", "80");
        boost::asio::ip::udp::resolver::iterator iter = resolver.resolve(query);
        boost::asio::ip::udp::endpoint endpoint = *iter;

        // Connect the socket to the external address
        socket.connect(endpoint);

        // Get the local endpoint of the socket
        boost::asio::ip::udp::endpoint local_endpoint = socket.local_endpoint();
        std::cout << "Local endpoint: " << local_endpoint << std::endl;
        socket.close();

        udp::endpoint introducer_endpoint = *resolver.resolve(udp::v4(), INTRODUCER, std::to_string(LISTEN_PORT)).begin();

        SWIM_server SWIM_server(io_context, LISTEN_PORT, local_endpoint, introducer_endpoint);
        io_context.run();
    } catch (std::exception& e) {
        std::cerr << e.what() << std::endl;
    }

    return 0;
}
