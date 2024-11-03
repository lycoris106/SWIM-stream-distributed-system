#ifndef DFS_MESSAGE_HPP
#define DFS_MESSAGE_HPP

#include <boost/asio.hpp>
#include <boost/archive/text_oarchive.hpp>
#include <boost/archive/text_iarchive.hpp>
#include <boost/serialization/base_object.hpp>
#include <boost/serialization/export.hpp>
#include <boost/serialization/string.hpp>
#include <boost/serialization/shared_ptr.hpp>
#include <iostream>
#include <sstream>

enum DFSMessageType {
    CLIENT_CREATE,
    CLIENT_CREATE_ACK,
    CLIENT_APPEND,
    CLIENT_APPEND_ACK,
    CLIENT_WRITE_START,
    CLIENT_WRITE_CHUNK,
    CLIENT_WRITE_CHUNK_ACK,
    CLIENT_WRITE_END,
    CLIENT_WRITE_ACK,
    SERVER_CREATE,
    SERVER_CREATE_ACK,
    SERVER_APPEND,
    SERVER_APPEND_ACK,
    SERVER_WRITE_START,
    SERVER_WRITE_START_ACK,
    SERVER_WRITE_CHUNK,
    SERVER_WRITE_CHUNK_ACK,
    SERVER_WRITE_END,
    SERVER_WRITE_ACK,
};

inline std::string get_message_type(DFSMessageType type) {
    switch (type) {
        case CLIENT_CREATE: return "CLIENT_CREATE";
        case CLIENT_CREATE_ACK: return "CLIENT_CREATE_ACK";
        case CLIENT_APPEND: return "CLIENT_APPEND";
        case CLIENT_APPEND_ACK: return "CLIENT_APPEND_ACK";
        case CLIENT_WRITE_START: return "CLIENT_WRITE_START";
        case CLIENT_WRITE_CHUNK: return "CLIENT_WRITE_CHUNK";
        case CLIENT_WRITE_CHUNK_ACK: return "CLIENT_WRITE_CHUNK_ACK";
        case CLIENT_WRITE_END: return "CLIENT_WRITE_END";
        case CLIENT_WRITE_ACK: return "CLIENT_WRITE_ACK";
        case SERVER_CREATE: return "SERVER_CREATE";
        case SERVER_CREATE_ACK: return "SERVER_CREATE_ACK";
        case SERVER_APPEND: return "SERVER_APPEND";
        case SERVER_APPEND_ACK: return "SERVER_APPEND_ACK";
        case SERVER_WRITE_START: return "SERVER_WRITE_START";
        case SERVER_WRITE_START_ACK: return "SERVER_WRITE_START_ACK";
        case SERVER_WRITE_CHUNK: return "SERVER_WRITE_CHUNK";
        case SERVER_WRITE_CHUNK_ACK: return "SERVER_WRITE_CHUNK_ACK";
        case SERVER_WRITE_END: return "SERVER_WRITE_END";
        case SERVER_WRITE_ACK: return "SERVER_WRITE_ACK";
        default: return "UNKNOWN";
    }
}

class DFSMessage {
public:
    DFSMessageType type;    // Type of message
    std::string content;    // Main message content
    bool success;           // Success flag for ACK messages

    // Default constructor for serialization
    DFSMessage() : type(CLIENT_CREATE), content(""), success(false) {}

    // Constructor for creating a message with content and type
    DFSMessage(DFSMessageType t, std::string c, bool s = false) : type(t), content(c), success(s) {}

    // Serialize function to support Boost.Serialization of this object
    template<class Archive>
    void serialize(Archive & ar, const unsigned int version) {
        (void)version;
        ar & type;
        ar & content;
        ar & success;
    }
};

inline std::string serialize_message(const DFSMessage& message) {
    std::ostringstream oss;
    boost::archive::text_oarchive oa(oss);
    oa << message;
    return oss.str();
}

inline DFSMessage deserialize_message(const std::string& data) {
    std::istringstream iss(data);
    boost::archive::text_iarchive ia(iss);
    DFSMessage message;
    ia >> message;
    return message;
}

#endif // DFS_MESSAGE_HPP