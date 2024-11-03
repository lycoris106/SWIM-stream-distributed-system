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

enum class DFSMessageType {
    CLIENT_CREATE,
    CLIENT_CREATE_ACK,
    CLIENT_APPEND,
    CLIENT_APPEND_ACK,
    CLIENT_WRITE_START,
    CLIENT_WRITE_CHUNK,
    CLIENT_WRITE_END,
    CLIENT_WRITE_ACK,
    SERVER_CREATE,
    SERVER_CREATE_ACK,
    SERVER_APPEND,
    SERVER_APPEND_ACK,
    SERVER_WRITE_START,
    SERVER_WRITE_CHUNK,
    SERVER_WRITE_END,
    SERVER_WRITE_ACK,
};

class DFSMessage {
public:
    virtual ~DFSMessage() = default;
    virtual DFSMessageType getType() const = 0;

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & type_;
        (void)version;
    }

protected:
    DFSMessageType type_;
};

class ClientCreateMessage : public DFSMessage {
public:
    std::string filename;

    ClientCreateMessage() { type_ = DFSMessageType::CLIENT_CREATE; }
    ClientCreateMessage(const std::string& filename) : filename(filename) { type_ = DFSMessageType::CLIENT_CREATE; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & filename;
        (void)version;
    }
};

class ClientCreateAckMessage : public DFSMessage {
public:
    bool success;

    ClientCreateAckMessage() { type_ = DFSMessageType::CLIENT_CREATE_ACK; }
    ClientCreateAckMessage(bool success) : success(success) { type_ = DFSMessageType::CLIENT_CREATE_ACK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & success;
        (void)version;
    }
};

class ClientAppendMessage : public DFSMessage {
public:
    std::string filename;

    ClientAppendMessage() { type_ = DFSMessageType::CLIENT_APPEND; }
    ClientAppendMessage(const std::string& filename) : filename(filename) { type_ = DFSMessageType::CLIENT_APPEND; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & filename;
        (void)version;
    }
};

class ClientAppendAckMessage : public DFSMessage {
public:
    bool success;

    ClientAppendAckMessage() { type_ = DFSMessageType::CLIENT_APPEND_ACK; }
    ClientAppendAckMessage(bool success) : success(success) { type_ = DFSMessageType::CLIENT_APPEND_ACK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        (void)version;
    }
};

class ClientWriteStartMessage : public DFSMessage {
public:
    std::string filename;

    ClientWriteStartMessage() { type_ = DFSMessageType::CLIENT_WRITE_START; }
    ClientWriteStartMessage(const std::string& filename) : filename(filename) { type_ = DFSMessageType::CLIENT_WRITE_START; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & filename;
        (void)version;
    }
};

class ClientWriteChunkMessage : public DFSMessage {
public:
    std::string content;

    ClientWriteChunkMessage() { type_ = DFSMessageType::CLIENT_WRITE_CHUNK; }
    ClientWriteChunkMessage(const std::string& content) : content(content) { type_ = DFSMessageType::CLIENT_WRITE_CHUNK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & content;
        (void)version;
    }
};

class ClientWriteEndMessage : public DFSMessage {
public:
    ClientWriteEndMessage() { type_ = DFSMessageType::CLIENT_WRITE_END; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        (void)version;
    }
};

class ClientWriteAckMessage : public DFSMessage {
public:
    ClientWriteAckMessage() { type_ = DFSMessageType::CLIENT_WRITE_ACK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        (void)version;
    }
};

class ServerCreateMessage : public DFSMessage {
public:
    std::string filename;

    ServerCreateMessage() { type_ = DFSMessageType::SERVER_CREATE; }
    ServerCreateMessage(const std::string& filename) : filename(filename) { type_ = DFSMessageType::SERVER_CREATE; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & filename;
        (void)version;
    }
};

class ServerCreateAckMessage : public DFSMessage {
public:
    bool success;

    ServerCreateAckMessage() { type_ = DFSMessageType::SERVER_CREATE_ACK; }
    ServerCreateAckMessage(bool success) : success(success) { type_ = DFSMessageType::SERVER_CREATE_ACK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & success;
        (void)version;
    }
};

class ServerAppendMessage : public DFSMessage {
public:
    std::string filename;

    ServerAppendMessage() { type_ = DFSMessageType::SERVER_APPEND; }
    ServerAppendMessage(const std::string& filename) : filename(filename) { type_ = DFSMessageType::SERVER_APPEND; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & filename;
        (void)version;
    }
};

class ServerAppendAckMessage : public DFSMessage {
public:
    bool success;

    ServerAppendAckMessage() { type_ = DFSMessageType::SERVER_APPEND_ACK; }
    ServerAppendAckMessage(bool success) : success(success) { type_ = DFSMessageType::SERVER_APPEND_ACK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & success;
        (void)version;
    }
};

class ServerWriteStartMessage : public DFSMessage {
public:
    std::string filename;

    ServerWriteStartMessage() { type_ = DFSMessageType::SERVER_WRITE_START; }
    ServerWriteStartMessage(const std::string& filename) : filename(filename) { type_ = DFSMessageType::SERVER_WRITE_START; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & filename;
        (void)version;
    }
};

class ServerWriteChunkMessage : public DFSMessage {
public:
    std::string content;

    ServerWriteChunkMessage() { type_ = DFSMessageType::SERVER_WRITE_CHUNK; }
    ServerWriteChunkMessage(const std::string& content) : content(content) { type_ = DFSMessageType::SERVER_WRITE_CHUNK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & content;
        (void)version;
    }
};

class ServerWriteEndMessage : public DFSMessage {
public:
    ServerWriteEndMessage() { type_ = DFSMessageType::SERVER_WRITE_END; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        (void)version;
    }
};

class ServerWriteAckMessage : public DFSMessage {
public:
    ServerWriteAckMessage() { type_ = DFSMessageType::SERVER_WRITE_ACK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        (void)version;
    }
};

BOOST_CLASS_EXPORT(ClientCreateMessage)
BOOST_CLASS_EXPORT(ClientCreateAckMessage)
BOOST_CLASS_EXPORT(ClientAppendMessage)
BOOST_CLASS_EXPORT(ClientAppendAckMessage)
BOOST_CLASS_EXPORT(ClientWriteStartMessage)
BOOST_CLASS_EXPORT(ClientWriteChunkMessage)
BOOST_CLASS_EXPORT(ClientWriteEndMessage)
BOOST_CLASS_EXPORT(ClientWriteAckMessage)
BOOST_CLASS_EXPORT(ServerCreateMessage)
BOOST_CLASS_EXPORT(ServerCreateAckMessage)
BOOST_CLASS_EXPORT(ServerAppendMessage)
BOOST_CLASS_EXPORT(ServerAppendAckMessage)
BOOST_CLASS_EXPORT(ServerWriteStartMessage)
BOOST_CLASS_EXPORT(ServerWriteChunkMessage)
BOOST_CLASS_EXPORT(ServerWriteEndMessage)
BOOST_CLASS_EXPORT(ServerWriteAckMessage)

inline std::string serialize_message(const DFSMessage& message) {
    std::ostringstream oss;
    boost::archive::text_oarchive oa(oss);
    oa << message;
    return oss.str();
}

inline std::shared_ptr<DFSMessage> deserialize_message(const std::string& data) {
    std::istringstream iss(data);
    boost::archive::text_iarchive ia(iss);
    std::shared_ptr<DFSMessage> message;
    ia >> message;
    std::cout << "Deserialized message of type: " << (int)message->getType() << std::endl;
    return message;
}

#endif // DFS_MESSAGE_HPP