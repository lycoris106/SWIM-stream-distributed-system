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
#include <boost/serialization/vector.hpp> 
#include <boost/serialization/utility.hpp>

#define STORM_PORT 5550
#define WORKER_STAGE1_PORT 5551
#define WORKER_RESULT1_PORT 5552
#define WORKER_STAGE2_PORT 5553
#define WORKER_RESULT2_PORT 5554


enum StormMessageType {
    START,    // Indicates the start of a stage
    DATA,     // For sending lines of the file
    DATA_END, // All stage data sent to server
    STORM_ACK,      // Acknowledgment from server or master
    RESULT,    // Result of operation
    RESULT_END
};

class StormMessage {
public:
    StormMessageType type;  // Type of the message
    long long id;           // ID of the tuple
    // std::string key;
    // std::string content;    // Content of the message
    std::vector<std::pair<std::string, std::string>> key_values; // Multiple keys and values

    // Default constructor for deserialization
    StormMessage() = default;

    // Constructor to create a message
    // StormMessage(StormMessageType type, const std::string& k, const std::string& content)
    //     : type(type), id(0), key(k), content(content) {}
    StormMessage(StormMessageType type, const std::string& k, const std::string& content)
         : type(type), id(0) {
            key_values.push_back(std::make_pair(k, content));
         }

    StormMessage(StormMessageType type, long long i, const std::string& k, const std::string& content)
         : type(type), id(i) {
            key_values.push_back(std::make_pair(k, content));
         }

    StormMessage(StormMessageType type, long long i, const std::vector<std::pair<std::string, std::string>>& kv)
         : type(type), id(i), key_values(kv) {}

    std::string get_first_key() const {
        return key_values.empty() ? "" : key_values[0].first;
    }

    std::string get_first_value() const {
        return key_values.empty() ? "" : key_values[0].second;
    }

    // Serialize function to support Boost.Serialization of this object
    template<class Archive>
    void serialize(Archive & ar, const unsigned int version) {
        (void)version;
        ar & type;
        ar & id;
        // ar & key;
        // ar & content;
        ar & key_values;
    }
};


inline std::string serialize_storm_msg(const StormMessage& message) {
    std::ostringstream oss;
    boost::archive::text_oarchive oa(oss);
    oa << message;
    return oss.str();
}

inline StormMessage deserialize_storm_msg(const std::string& data) {
    std::istringstream iss(data);
    boost::archive::text_iarchive ia(iss);
    StormMessage message;
    ia >> message;
    return message;
}

#endif