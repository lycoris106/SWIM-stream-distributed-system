#include <boost/asio.hpp>
#include <deque>
#include <unordered_set>
#include <mutex>
#include <iostream>

#define LISTEN_PORT 4950
#define PING_ROUNDS 5
#define PING_INTERVAL 2000ms
#define PING_TIMEOUT 1900ms
#define FAIL_TIMEOUT 8500ms
#define CLEANUP_INTERVAL 300s
#define MAX_QUEUE_SIZE 8
#define LOGNAME "server.log"
#define INTRODUCER "fa24-cs425-5306.cs.illinois.edu"
// #define INTRODUCER "localhost"

using boost::asio::ip::udp;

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

class SWIM_server {
public:
    SWIM_server(boost::asio::io_context& io_context, unsigned short port): io_context_(io_context),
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
                // local host 127.0.0.1
                //endpoint = *resolver_.resolve(udp::v4(), "localhost", std::to_string(port)).begin();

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

            // read_input();
            start_receive();
            schedule_ping();
        }

    void registerMemberCallback(std::function<void(const std::vector<Member>&)> callback);

    void registerJoinCallback(std::function<void(const Member&)> callback);

    void registerFailureCallback(std::function<void(const Member&)> callback);

    Member get_local_member() {
        for (auto& member : member_list) {
            if (member.endpoint == local_endpoint) {
                return member;
            }
        }
        return Member();
    }

    void process_input(const std::string& input);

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
    std::function<void(const std::vector<Member>&)> member_callback_;
    std::function<void(const Member&)> join_callback_;
    std::function<void(const Member&)> failure_callback_;

    bool memberExists(const std::vector<Member>& members, const Member& new_member);

    void addMessage(const QueuedMessage& msg, bool front=false);

    void start_receive();

    void process_message(const Message& msg, udp::endpoint remote_endpoint);

    void restore_suspected_nodes();

    void do_suspect(const Message& msg);

    void do_alive(const Message& msg);

    void do_failure(const Message& msg);

    void do_join(const Message& msg);

    void do_suspicions_mode(const Message& msg);

    void schedule_ping();

    void send_ping();

    void send_ACK(const Message& msg, const udp::endpoint& remote_endpoint);

    void start_suspect_timeout(Member member);

    void start_fail_timeout(Member member);

    void handle_fail_timeout(Member member, const boost::system::error_code& ec);

    void send_join();

    void add_suspicion_mode_msg();

    void read_input();
};