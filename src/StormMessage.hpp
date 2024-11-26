#ifndef STORM_MESSAGE_HPP
#define STORM_MESSAGE_HPP

#include <string>
#include <sstream>
#include <iostream>
#include <boost/archive/text_oarchive.hpp>
#include <boost/archive/text_iarchive.hpp>
#include <boost/serialization/base_object.hpp>
#include <boost/serialization/export.hpp>
#include <boost/serialization/string.hpp>
#include <boost/serialization/shared_ptr.hpp>

enum StormMessageType {
    START,    // Indicates the start of a stage
    DATA,     // For sending lines of the file
    DATA_END, // All stage data sent to server
    ACK,      // Acknowledgment from server
    RESULT,    // Result of operation
    RESULT_END
};

class StormMessage {
public:
    StormMessageType type;       // Type of the message
    std::string key;
    std::string content;    // Content of the message

    // Default constructor for deserialization
    StormMessage() = default;

    // Constructor to create a message
    StormMessage(StormMessageType type, const std::string& k, const std::string& content)
        : type(type), key(k), content(content) {}

    // Serialize function to support Boost.Serialization of this object
    template<class Archive>
    void serialize(Archive & ar, const unsigned int version) {
        (void)version;
        ar & type;
        ar & key;
        ar & content;
    }
};

// inline std::string serialize_message(const StormMessage& message) {
//     // Simple custom serialization format
//     return std::to_string(static_cast<int>(message.type)) + ":" + message.content;
// }

// inline StormMessage deserialize_message(const std::string& data) {
//     // Find the first ':' to split type and content
//     size_t delimiter = data.find(':');
//     if (delimiter == std::string::npos) {
//         std::cerr << "Invalid message format" << std::endl;
//         return StormMessage();
//     }

//     int typeInt = std::stoi(data.substr(0, delimiter));
//     StormMessageType type = static_cast<StormMessageType>(typeInt);
//     std::string content = data.substr(delimiter + 1);

//     return StormMessage(type, content);
// }

inline std::string serialize_message(const StormMessage& message) {
    std::ostringstream oss;
    boost::archive::text_oarchive oa(oss);
    oa << message;
    return oss.str();
}

inline StormMessage deserialize_message(const std::string& data) {
    std::istringstream iss(data);
    boost::archive::text_iarchive ia(iss);
    StormMessage message;
    ia >> message;
    return message;
}

#endif