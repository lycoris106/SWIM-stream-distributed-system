#include <boost/serialization/string.hpp>
#include <boost/serialization/serialization.hpp>
#include <boost/asio.hpp>
#include <boost/archive/text_oarchive.hpp>
#include <boost/archive/text_iarchive.hpp>
#include <boost/asio/steady_timer.hpp>
#include <sstream>
#include <iostream>
#include <fstream>
#include <array>
#include <chrono>
#include <mutex>
#include <deque>
#include <unordered_set>
#include <boost/serialization/split_free.hpp>
#include <boost/serialization/vector.hpp>
#include <unordered_set>

#define LISTEN_PORT 6950
#define PING_INTERVAL 2000ms
#define PING_TIMEOUT 1900ms
#define FAIL_TIMEOUT 8500ms
#define CLEANUP_INTERVAL 300s
#define PING_ROUNDS 5
#define MAX_QUEUE_SIZE 8
#define LOGNAME "server.log"
#define INTRODUCER "fa24-cs425-5306.cs.illinois.edu"

using boost::asio::ip::udp;
using namespace std::chrono_literals;

std::mutex log_mutex;

enum class LogLevel {
    INFO,
    WARNING,
    ERROR,
    DEBUG
};

std::string getCurrentTime() {
    auto now = std::time(nullptr);
    std::tm* localTime = std::localtime(&now);
    std::ostringstream oss;
    oss << std::put_time(localTime, "%Y-%m-%d %H:%M:%S");
    return oss.str();
}

std::string logLevelToString(LogLevel level) {
    switch (level) {
        case LogLevel::INFO:    return "INFO";
        case LogLevel::WARNING: return "WARNING";
        case LogLevel::ERROR:   return "ERROR";
        default:                return "UNKNOWN";
    }
}

void logMessage(LogLevel level, const std::string& message) {
    std::lock_guard<std::mutex> lock(log_mutex);

    std::ofstream logFile(LOGNAME, std::ios_base::app);
    if (logFile.is_open()) {
        logFile << "[" << getCurrentTime() << "] "
                << "[" << logLevelToString(level) << "] "
                << message << std::endl;
        logFile.close();
    }

    // std::cout << "[" << getCurrentTime() << "] "
    //           << "[" << logLevelToString(level) << "] "
    //           << message << std::endl;
}

// Define the types of messages that can be sent or received
enum MessageType {
    PING,   // Used to manage ping operations
    ACK,    // Acknowledgments for received pings
    JOIN,   // Joining the group
    MEMBER,  // Member list
};

enum MessageContentType {
    NORMAL,
    DIS_SUSPECT,
    DIS_ALIVE,
    DIS_FAILURE,
    DIS_JOIN,
    DIS_SUSPICION_MODE,
};

enum class Status {
    ALIVE,
    SUSPECTED
};



// The Message struct encapsulates all data for messages sent between the client and server
struct Message {
    std::string content;  // Main message content
    unsigned pingId;      // Unique identifier for each ping
    std::string id;       // Unique identifier for each msg (not ping)
    MessageType type;     // Type of message
    MessageContentType content_type;     // Type of message content

    // Default constructor for serialization
    Message() : content(""), pingId(0), id(""), type(PING), content_type(NORMAL) {}

    // Constructor for creating a message with content, id, and type
    Message(std::string c, unsigned int p, std::string i, MessageType t, MessageContentType ct) : content(c), pingId(p), id(i), type(t), content_type(ct) {}

    // Serialize function to support Boost.Serialization of this object
    template<class Archive>
    void serialize(Archive & ar, const unsigned int version) {
        (void)version;
        ar & content;
        ar & pingId;
        ar & id;
        ar & type;
        ar & content_type;
    }
};

struct Member {
    udp::endpoint endpoint;
    std::time_t timestamp;

    Member() = default;

    Member(const udp::endpoint& ep, std::time_t ts)
        : endpoint(ep), timestamp(ts) {}

    bool operator==(const Member& other) const {
        // return endpoint == other.endpoint;
        return endpoint == other.endpoint && timestamp == other.timestamp;
    }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int) {
        ar & endpoint;
        ar & timestamp;
    }
};

struct EndpointHash {
    std::size_t operator()(const udp::endpoint& endpoint) const {
        return std::hash<std::string>()(endpoint.address().to_string()) ^ std::hash<unsigned short>()(endpoint.port());
    }
};

struct EndpointEqual {
    bool operator()(const udp::endpoint& lhs, const udp::endpoint& rhs) const {
        return lhs.address() == rhs.address() && lhs.port() == rhs.port();
    }
};

// struct MessageHash {
//     size_t operator()(const Message& msg) const {
//         std::hash<std::string> hasher;
//         // return hasher(msg.content) ^ (hasher(std::to_string(msg.id)) << 1) ^ (hasher(std::to_string(msg.type)) << 2);
//         return hasher(msg.content) ^ (hasher(std::to_string(msg.type)) << 1);
//     }
// };

// struct MessageEqual {
//     bool operator()(const Message& lhs, const Message& rhs) const {
//         // return lhs.id == rhs.id && lhs.type == rhs.type && lhs.content == rhs.content;
//         return lhs.content == rhs.content && lhs.type == rhs.type;
//     }
// };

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
    SWIM_server(boost::asio::io_context& io_context, unsigned short port)
        : io_context_(io_context),
          resolver_(io_context),
          socket_(io_context, udp::endpoint(udp::v4(), port)),
          suspicion_mode_(false),
          leave_mode_(false),
          ping_timer_(io_context),
          ping_timeout_timer_(io_context),
          cleanup_timer_(io_context),
          ping_id_(0),
          msg_id_(0),
          input_stream_(io_context, ::dup(STDIN_FILENO)) {
        try
        {
            boost::asio::ip::udp::resolver::query query(boost::asio::ip::udp::v4(), "8.8.8.8", "80");
            boost::asio::ip::udp::resolver::iterator iter = resolver_.resolve(query);
            boost::asio::ip::udp::endpoint endpoint = *iter;

            socket_.connect(endpoint);
            local_endpoint = socket_.local_endpoint();
            local_identifier = local_endpoint.address().to_string();
            std::cout << "Local endpoint: " << local_endpoint << std::endl;
            socket_.close();

            introducer_endpoint = *resolver_.resolve(udp::v4(), INTRODUCER, std::to_string(LISTEN_PORT)).begin();
            std::cout << "Introducer endpoint: " << introducer_endpoint << std::endl;
        }
        catch(const std::exception& e)
        {
            std::cerr << e.what() << '\n';
        }

        socket_ = udp::socket(io_context, local_endpoint);
        member_list.push_back(Member(local_endpoint, std::time(nullptr)));

        read_input();
        start_receive();
        schedule_ping();
    }

private:
    boost::asio::io_context& io_context_;
    udp::resolver resolver_;
    udp::socket socket_;
    bool suspicion_mode_;
    bool leave_mode_;
    udp::endpoint local_endpoint;
    std::string local_identifier;
    Member local_member;
    udp::endpoint introducer_endpoint;
    boost::asio::steady_timer ping_timer_;
    boost::asio::steady_timer ping_timeout_timer_;
    boost::asio::steady_timer cleanup_timer_;
    unsigned int ping_id_;
    unsigned int msg_id_;
    std::mutex memberlist_mutex;
    std::mutex memberId_mutex;
    std::mutex suspectSet_mutex;
    std::array<char, 1024> recv_buffer_;
    std::vector<Member> member_list;
    std::unordered_set<std::string> processed_msg;
    std::unordered_map<udp::endpoint, std::shared_ptr<boost::asio::steady_timer>, EndpointHash, EndpointEqual> suspected_nodes;
    int member_id;
    boost::asio::posix::stream_descriptor input_stream_;
    boost::asio::streambuf input_buffer_;
    std::deque<QueuedMessage> message_queue;
    // std::unordered_set<Message, MessageHash, MessageEqual> message_set;
    std::mutex message_queue_mutex;

    bool memberExists(const std::vector<Member>& members, const Member& new_member) {
        return std::find_if(members.begin(), members.end(),
            [&new_member](const Member& member) {
                return member.endpoint == new_member.endpoint; // Compare based on endpoint
            }) != members.end();
    }

    void addMessage(const QueuedMessage& msg, bool front=false) {
        if (processed_msg.find(msg.message.id) == processed_msg.end()) {
            if (front)
                message_queue.push_front(msg);
            else
                message_queue.push_back(msg);
            processed_msg.insert(msg.message.id);

            if (message_queue.size() > MAX_QUEUE_SIZE) {
                logMessage(LogLevel::WARNING, "Exceeded Maximum Queue size, dropping the oldest...");
                message_queue.pop_front();  // Remove oldest message if queue is full
            }
        }
        else {
            // logMessage(LogLevel::INFO, "Skipping processed message " + msg.message.id);
            std::cout << "Skipping processed message " + msg.message.id << std::endl;
        }
    }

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
                    // std::cout << "Received: " << msg.content << ", ID: " << msg.id << std::endl;
                    process_message(msg, *remote_endpoint);
                }
                start_receive();
            });
    }

    void process_message(const Message& msg, udp::endpoint remote_endpoint) {
        if (leave_mode_) {
            logMessage(LogLevel::WARNING, "Received message in leave mode, skipping...");
            return;
        }

        if (msg.type == PING && msg.content_type == NORMAL) {
            logMessage(LogLevel::INFO, "Received Ping with ID: " + msg.pingId);
            // std::cout << "Received Ping with ID: " << msg.id << std::endl;
            // Send an ACK back to the sender
            send_ACK(msg, remote_endpoint);
        }
        else if (msg.type == ACK) {
            if (msg.pingId == ping_id_) {
                // std::cout << "ACK received for Ping ID " << msg.id << " from " << remote_endpoint <<  "." << std::endl;
                // Cancel the ping timeout timer as the ACK was received in time
                ping_timeout_timer_.cancel();
                if (suspicion_mode_)
                    restore_suspected_nodes();
                
                if (msg.content_type != NORMAL) {
                    std::cout << "Received ACK with content type: " << msg.content_type << std::endl;
                    Message new_msg(msg);
                    new_msg.type = PING;
                    if (msg.content_type == DIS_SUSPECT) {
                        do_suspect(new_msg);
                    } else if (msg.content_type == DIS_ALIVE) {
                        do_alive(new_msg);
                    } else if (msg.content_type == DIS_FAILURE) {
                        do_failure(new_msg);
                    } else if (msg.content_type == DIS_JOIN) {
                        do_join(new_msg);
                    } else if (msg.content_type == DIS_SUSPICION_MODE) {
                        do_suspicions_mode(new_msg);
                    }
                }
            }
        }
        else if (msg.type == JOIN) {
            logMessage(LogLevel::INFO, "Received JOIN message from " + remote_endpoint.address().to_string());
            // std::cout << "Received JOIN message from " << remote_endpoint << std::endl;
            std::lock_guard<std::mutex> memberlist_lock(memberlist_mutex);
            Member joined_member(remote_endpoint, std::time(nullptr));
            if (!memberExists(member_list, joined_member)) {
                member_list.push_back(joined_member);
            }

            Message member_list_msg("Member", 0, "", MEMBER, NORMAL);
            std::ostringstream os;
            boost::archive::text_oarchive oa(os);
            oa << member_list;  // Serialize the vector directly
            member_list_msg.content = os.str();

            std::ostringstream os2;
            boost::archive::text_oarchive oa2(os2);
            oa2 << member_list_msg;
            auto buf = os2.str();
            logMessage(LogLevel::INFO, "Sending MEMBER message:" + buf + " to " + remote_endpoint.address().to_string());
            // std::cout << "Sending MEMBER message to " << buf << std::endl;
            socket_.async_send_to(
                boost::asio::buffer(buf.data(), buf.size()), remote_endpoint,
                [this](boost::system::error_code, std::size_t) {});

            // Append PING_JOIN message to the queue
            {
                std::lock_guard<std::mutex> lock(message_queue_mutex);
                msg_id_ = (msg_id_ == INT_MAX)? 0 : msg_id_+1;
                Message join_msg("", 0, local_identifier+"-"+std::to_string(msg_id_), PING, DIS_JOIN);
                std::ostringstream os;
                boost::archive::text_oarchive oa(os);
                oa << joined_member;
                join_msg.content = os.str();

                QueuedMessage qm(join_msg);
                addMessage(qm);
            }
        }
        else if (msg.type == MEMBER) {
            logMessage(LogLevel::INFO, "Received MEMBER message from " + remote_endpoint.address().to_string());
            // std::cout << "Received MEMBER message from " << remote_endpoint << std::endl;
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
            local_member = member_list.back();
        }

        else if (msg.type == PING && msg.content_type == DIS_SUSPECT) {
            do_suspect(msg);

            send_ACK(msg, remote_endpoint);
        }
        else if (msg.type == PING && msg.content_type == DIS_ALIVE) {
            do_alive(msg);

            send_ACK(msg, remote_endpoint);
        }
        else if (msg.type == PING && msg.content_type == DIS_FAILURE) {
            do_failure(msg);

            send_ACK(msg, remote_endpoint);
        }
        else if (msg.type == PING && msg.content_type == DIS_JOIN) {
            do_join(msg);

            send_ACK(msg, remote_endpoint);
        }
        else if (msg.type == PING && msg.content_type == DIS_SUSPICION_MODE) {
            do_suspicions_mode(msg);

            send_ACK(msg, remote_endpoint);
        }
        else {
            logMessage(LogLevel::WARNING, "Received unknown message type, skipping...");
        }
    }

    void restore_suspected_nodes() {
        std::lock_guard<std::mutex> lock(memberlist_mutex);
        std::lock_guard<std::mutex> lock2(memberId_mutex);
        if (suspected_nodes.count(member_list[member_id].endpoint) > 0) {
            std::lock_guard<std::mutex> lock(suspectSet_mutex);
            logMessage(LogLevel::INFO, "Removing member_id " + std::to_string(member_id) + " from suspect set.");
            // std::cout << "Removing member_id " << member_id << " from suspect set." << std::endl;
            suspected_nodes[member_list[member_id].endpoint]->cancel();
            suspected_nodes.erase(member_list[member_id].endpoint);

            // Send ping alive
            {
                std::lock_guard<std::mutex> lock(message_queue_mutex);
                msg_id_ = (msg_id_ == INT_MAX)? 0 : msg_id_+1;
                Message alive_msg("", 0, local_identifier+"-"+std::to_string(msg_id_), PING, DIS_ALIVE);
                std::ostringstream os;
                boost::archive::text_oarchive oa(os);
                oa << member_list[member_id];
                alive_msg.content = os.str();

                std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
                QueuedMessage qm(alive_msg);
                addMessage(qm, true);
            }
        }
    }

    void do_suspect(const Message& msg) {
        if (!suspicion_mode_) {
            logMessage(LogLevel::WARNING, "Received PING_SUSPECT in non-sus mode, skipped");
            // std::cout << "Received PING_SUSPECT in non-sus mode, skipped" << std::endl;
            return;
        }

        // std::cout << "Received PING_SUSPECT message from " << remote_endpoint << std::endl;
        Member suspected_member;
        std::istringstream is(msg.content);
        boost::archive::text_iarchive ia(is);
        ia >> suspected_member;
        logMessage(LogLevel::INFO, "Received PING_SUSPECT of suspected member: " + suspected_member.endpoint.address().to_string());
        std::cout << "Received PING_SUSPECT of suspected member: " << suspected_member.endpoint << std::endl;
        std::lock_guard<std::mutex> memberlist_lock(memberlist_mutex);
        if (local_endpoint == suspected_member.endpoint) {
            std::lock_guard<std::mutex> lock(message_queue_mutex);
            msg_id_ = (msg_id_ == INT_MAX)? 0 : msg_id_+1;
            Message alive_msg("", 0, local_identifier+"-"+std::to_string(msg_id_), PING, DIS_ALIVE);
            std::ostringstream os;
            boost::archive::text_oarchive oa(os);
            oa << suspected_member;
            alive_msg.content = os.str();

            std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
            QueuedMessage qm(alive_msg);
            addMessage(qm, true);
        } else if (!memberExists(member_list, suspected_member)) { 
            logMessage(LogLevel::INFO, "Suspected member not in member list, skipping...");
        } else {
            std::lock_guard<std::mutex> lock(suspectSet_mutex);
            // Add the target to the suspect set if not already
            if (suspected_nodes.count(suspected_member.endpoint) <= 0) { // if not already set
                auto timer = std::make_shared<boost::asio::steady_timer>(io_context_);
                timer->expires_after(FAIL_TIMEOUT);

                // Store the endpoint and timer

                suspected_nodes[suspected_member.endpoint] = timer;

                start_fail_timeout(suspected_member);

                std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
                QueuedMessage qm(msg);
                addMessage(qm);
            }
        }
    }

    void do_alive(const Message& msg) {
        Member alive_member;
        std::istringstream is(msg.content);
        boost::archive::text_iarchive ia(is);
        ia >> alive_member;
        logMessage(LogLevel::INFO, "Received PING_ALIVE of alive member: " + alive_member.endpoint.address().to_string());

        std::lock_guard<std::mutex> lock(suspectSet_mutex);
        if (suspected_nodes.count(alive_member.endpoint) > 0) {
            logMessage(LogLevel::INFO, "Removing alive member from suspect set.");
            suspected_nodes[alive_member.endpoint]->cancel();
            suspected_nodes.erase(alive_member.endpoint);

            std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
            QueuedMessage qm(msg);
            addMessage(qm);
        }
    }

    void do_failure(const Message& msg) {
        // std::cout << "Received PING_FAILURE message from " << remote_endpoint << std::endl;
        Member failed_member;
        std::istringstream is(msg.content);
        boost::archive::text_iarchive ia(is);
        ia >> failed_member;
        logMessage(LogLevel::INFO, "Received PING_FAILURE of failed member: " + failed_member.endpoint.address().to_string());
        // std::cout << "Failed member: " << failed_member.endpoint << std::endl;

        std::lock_guard<std::mutex> memberlist_lock(memberlist_mutex);
        auto original_size = member_list.size();
        member_list.erase(std::remove(member_list.begin(), member_list.end(), failed_member), member_list.end());
        auto new_size = member_list.size();

        if (original_size != new_size) {
            logMessage(LogLevel::INFO, "Removed failed endpoint from member list.");
            // std::cout << "Removed failed endpoint from member list." << std::endl;

            std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
            QueuedMessage qm(msg);
            addMessage(qm);
        }

        if (suspected_nodes.count(failed_member.endpoint) > 0) {
            logMessage(LogLevel::INFO, "Removing failed member from suspect set.");
            suspected_nodes[failed_member.endpoint]->cancel();
            suspected_nodes.erase(failed_member.endpoint);
        }
    }
    
    void do_join(const Message& msg) {
        // std::cout << "Received PING_JOIN message from " << remote_endpoint << std::endl;
        Member joined_member;
        std::istringstream is(msg.content);
        boost::archive::text_iarchive ia(is);
        ia >> joined_member;
        logMessage(LogLevel::INFO, "Received PING_JOIN message of " + joined_member.endpoint.address().to_string());
        // std::cout << "Joined endpoint: " << joined_member.endpoint << std::endl;

        // Check if the endpoint is already in the member list
        std::lock_guard<std::mutex> memberlist_lock(memberlist_mutex);
        if (!memberExists(member_list, joined_member)) {
            member_list.push_back(joined_member);
            logMessage(LogLevel::INFO, "Added joined endpoint to member list.");
            // std::cout << "Added joined endpoint to member list." << std::endl;
        }

        std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
        QueuedMessage qm(msg);
        addMessage(qm);
    }

    void do_suspicions_mode(const Message& msg) {
        logMessage(LogLevel::INFO, "Received PING_SUSPICION_MODE message");
        suspicion_mode_ = msg.content == "enable";

        std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
        QueuedMessage qm(msg);
        addMessage(qm);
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
        // std::cout << "member list to ping: " << std::endl;
        // for (const auto& member : member_list) {
        //     std::cout << member.endpoint.address().to_string() << ":" << member.endpoint.port() << " (" << member.timestamp << ")" << std::endl;
        // }

        std::lock_guard<std::mutex> lock(memberlist_mutex);
        std::lock_guard<std::mutex> lock2(memberId_mutex);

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
        ping_id_ += 1;
        Message ping("Ping", ping_id_, "", PING, NORMAL);
        std::lock_guard<std::mutex> lock3(message_queue_mutex);
        while (message_queue.size() > 0) {
            QueuedMessage& qm = message_queue.front();
            if (qm.rounds_remaining-- == 0) { // Remove message from queue
                // message_set.erase(qm.message);
                // std::cout << "Removed message from queue: " << qm.message.content << std::endl;
                message_queue.pop_front();
            }
            else {
                ping = qm.message;
                ping.pingId = ping_id_;
                logMessage(LogLevel::INFO, "Sending queued message: " + ping.content);
                std::cout << "Sending queued message: " << ping.content << ", msg type: " << ping.content_type << std::endl;
                // std::cout << "Sending queued message: " << ping.content << std::endl;
                break;
            }
        }
        std::ostringstream os;
        boost::archive::text_oarchive oa(os);
        oa << ping;
        auto buf = os.str();
        if (suspicion_mode_) {
            socket_.async_send_to(
            boost::asio::buffer(buf.data(), buf.size()), member_list[member_id].endpoint,
            [this](boost::system::error_code, std::size_t) {
                start_suspect_timeout(member_list[member_id]);
            });
        } else {
            socket_.async_send_to(
            boost::asio::buffer(buf.data(), buf.size()), member_list[member_id].endpoint,
            [this](boost::system::error_code, std::size_t) {
                start_fail_timeout(member_list[member_id]);
            });
        }
        logMessage(LogLevel::INFO, "Ping sent with pingID: " + std::to_string(ping_id_)
         + " to " + member_list[member_id].endpoint.address().to_string());
        // std::cout << "Ping sent with ID: " << ping_id_ << " to " << member_list[member_id].endpoint << std::endl;
    }

    void send_ACK(const Message& msg, const udp::endpoint& remote_endpoint) {
        Message ack("ACK", msg.pingId, msg.id, ACK, NORMAL);
        std::lock_guard<std::mutex> lock(message_queue_mutex);
        while (message_queue.size() > 0) {
            QueuedMessage& qm = message_queue.front();
            if (qm.rounds_remaining-- == 0) { // Remove message from queue
                // message_set.erase(qm.message);
                // std::cout << "Removed message from queue: " << qm.message.content << std::endl;
                message_queue.pop_front();
            }
            else {
                ack = qm.message;
                ack.type = ACK;
                ack.pingId = msg.pingId;
                logMessage(LogLevel::INFO, "Sending queued message: " + ack.content);
                // std::cout << "Sending queued message: " << ping.content << std::endl;
                break;
            }
        }

        std::ostringstream os;
        boost::archive::text_oarchive oa(os);
        oa << ack;
        auto buf = os.str();
        socket_.async_send_to(
            boost::asio::buffer(buf.data(), buf.size()), remote_endpoint,
            [this](boost::system::error_code, std::size_t) {});
    }

    void start_suspect_timeout(Member member) {
        ping_timeout_timer_.expires_after(PING_TIMEOUT);  // Set the timeout for ACK
        ping_timeout_timer_.async_wait([this, member](const boost::system::error_code& ec) {
            if (!ec) {
                // std::cout << "Timeout occurred for Ping ID " << ping_id_ << "; no ACK received." << std::endl;
                // Add to suspect set
                auto timer = std::make_shared<boost::asio::steady_timer>(io_context_);
                timer->expires_after(FAIL_TIMEOUT);
                std::lock_guard<std::mutex> lock(suspectSet_mutex);
                // Store the endpoint and timer
                if (suspected_nodes.count(member.endpoint) > 0) return;

                suspected_nodes[member.endpoint] = timer;
                // std::cout << "Timer set for "<< member.endpoint.address().to_string() << std::endl;

                msg_id_ = (msg_id_ == INT_MAX)? 0 : msg_id_+1;
                Message suspect_msg("", 0, local_identifier+"-"+std::to_string(msg_id_), PING, DIS_SUSPECT);
                std::ostringstream os;
                boost::archive::text_oarchive oa(os);
                oa << member;
                suspect_msg.content = os.str();

                std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
                QueuedMessage qm(suspect_msg);
                addMessage(qm);



                // Setup the timeout handler
                start_fail_timeout(member);
            }
        });
    }

    void start_fail_timeout(Member member) {
        if (suspicion_mode_) {
            suspected_nodes[member.endpoint]->async_wait(
                std::bind(&SWIM_server::handle_fail_timeout, this, member, std::placeholders::_1)
            );
        } else {
            // std::cout << "Setting Failure Timeout (non-sus)" << std::endl;
            ping_timeout_timer_.expires_after(PING_TIMEOUT);  // Set the timeout for ACK to 5 seconds
            ping_timeout_timer_.async_wait(
                std::bind(&SWIM_server::handle_fail_timeout, this, member, std::placeholders::_1)
            );
        }

    }

    void handle_fail_timeout(Member member, const boost::system::error_code& ec) {
        if (!ec) {
            // std::cout << "Failure timeout occurred" << std::endl;
            std::lock_guard<std::mutex> lock(memberlist_mutex);

            // Remove from the member list
            auto original_size = member_list.size();
            member_list.erase(std::remove(member_list.begin(), member_list.end(), member), member_list.end());

            auto new_size = member_list.size();

            if (original_size != new_size) {
                logMessage(LogLevel::INFO, "Removed failed endpoint " + member.endpoint.address().to_string() + " from member list due to timeout.");
                // std::cout << "Removed failed endpoint from member list due to timeout." << std::endl;
            }

            // if (suspicion_mode_) {
            if (suspected_nodes.count(member.endpoint) > 0) {
                suspected_nodes.erase(member.endpoint);
            }

            // Send a PING_FAILURE message
            msg_id_ = (msg_id_ == INT_MAX)? 0 : msg_id_+1;
            Message failure_msg("", 0, local_identifier+"-"+std::to_string(msg_id_), PING, DIS_FAILURE);
            std::ostringstream os;
            boost::archive::text_oarchive oa(os);
            oa << member;
            failure_msg.content = os.str();

            std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
            QueuedMessage qm(failure_msg);
            addMessage(qm);
        }
    }

    void send_join() {
        Message join("Join", 0, "", JOIN, NORMAL);
        // std::cout << "Send JOIN message to: " << introducer_endpoint << std::endl;
        std::ostringstream os;
        boost::archive::text_oarchive oa(os);
        oa << join;
        auto buf = os.str();
        socket_.async_send_to(
            boost::asio::buffer(buf.data(), buf.size()), introducer_endpoint,
            [this](boost::system::error_code, std::size_t) {});
    }

    void add_suspicion_mode_msg() {
        msg_id_ = (msg_id_ == INT_MAX)? 0 : msg_id_+1;
        Message sus_mode_msg("", 0, local_identifier+"-"+std::to_string(msg_id_), PING, DIS_SUSPICION_MODE);
        sus_mode_msg.content = suspicion_mode_ ? "enable" : "disable";

        std::lock_guard<std::mutex> message_queue_lock(message_queue_mutex);
        QueuedMessage qm(sus_mode_msg);
        addMessage(qm);
    }

    void read_input() {
        boost::asio::async_read_until(input_stream_, input_buffer_, '\n',
            [this](const boost::system::error_code& ec, std::size_t length) {
                (void)length;
                if (!ec) {
                    std::istream is(&input_buffer_);
                    std::string line;
                    std::getline(is, line);
                    if (line == "join") {
                        leave_mode_ = false;
                        send_join();
                    }
                    else if (line == "list_self") {
                        std::cout << "local_endpoint: " << local_member.endpoint << "(" << local_member.timestamp << ")" << std::endl;
                    }
                    else if (line == "list_mem") {
                        std::lock_guard<std::mutex> lock(memberlist_mutex);
                        for (const auto& member : member_list) {
                            std::cout << "Member: " <<
                            member.endpoint.address().to_string() << ":" << member.endpoint.port() << " (" << member.timestamp << ")" << std::endl;
                        }
                    }
                    else if (line == "list_suspected") {
                        std::lock_guard<std::mutex> lock(suspectSet_mutex);
                        for (const auto& suspected : suspected_nodes) {
                            std::cout << "Suspected: " << suspected.first << std::endl;
                        }
                    }
                    else if (line == "enable_sus") {
                        suspicion_mode_ = true;
                        add_suspicion_mode_msg();
                    }
                    else if (line == "disable_sus") {
                        suspicion_mode_ = false;
                        add_suspicion_mode_msg();
                    }
                    else if (line == "status_sus") {
                        if (suspicion_mode_) {
                            std::cout << "Suspicion: enabled" << std::endl;
                        } else {
                            std::cout << "Suspicion: disabled" << std::endl;
                        }
                    }
                    else if (line == "leave") {
                        leave_mode_ = true;
                        member_list = {Member(local_endpoint, std::time(nullptr))};
                        std::lock_guard<std::mutex> lock(message_queue_mutex);
                        std::lock_guard<std::mutex> lock2(suspectSet_mutex);
                        processed_msg.clear();
                        message_queue.clear();
                        suspected_nodes.clear();
                    }
                    // Schedule the next read operation
                    read_input();
                } else {
                    std::cerr << "Input read failed: " << ec.message() << std::endl;
                }
            });
    }
};


int main() {
    try {
        if (std::ifstream(LOGNAME)) {
            std::remove(LOGNAME);
        }
        std::ofstream logFile(LOGNAME);
        if (logFile.is_open()) {
            std::cout << "Log file created.\n";
            logFile.close();
        } else {
            std::cerr << "Error creating the log file.\n";
        }

        boost::asio::io_context io_context;
        SWIM_server SWIM_server(io_context, LISTEN_PORT);
        io_context.run();
    } catch (std::exception& e) {
        std::cerr << e.what() << std::endl;
    }

    return 0;
}
