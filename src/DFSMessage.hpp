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
    CLIENT_WRITE_START,
    CLIENT_WRITE_CHUNK,
    CLIENT_WRITE_END,
    CLIENT_WRITE_ACK,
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

class ClientWriteStartMessage : public DFSMessage {
public:
    ClientWriteStartMessage() { type_ = DFSMessageType::CLIENT_WRITE_START; }
    ClientWriteStartMessage(const std::string& filename) : filename_(filename) { type_ = DFSMessageType::CLIENT_WRITE_START; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & filename_;
        (void)version;
    }

    std::string filename_;
};

class ClientWriteChunkMessage : public DFSMessage {
public:
    ClientWriteChunkMessage() { type_ = DFSMessageType::CLIENT_WRITE_CHUNK; }
    ClientWriteChunkMessage(const std::string& content) : content_(content) { type_ = DFSMessageType::CLIENT_WRITE_CHUNK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & content_;
        (void)version;
    }

    std::string content_;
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

class ServerWriteStartMessage : public DFSMessage {
public:
    ServerWriteStartMessage() { type_ = DFSMessageType::SERVER_WRITE_START; }
    ServerWriteStartMessage(const std::string& filename) : filename_(filename) { type_ = DFSMessageType::SERVER_WRITE_START; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & filename_;
        (void)version;
    }

    std::string filename_;
};

class ServerWriteChunkMessage : public DFSMessage {
public:
    ServerWriteChunkMessage() { type_ = DFSMessageType::SERVER_WRITE_CHUNK; }
    ServerWriteChunkMessage(const std::string& content) : content_(content) { type_ = DFSMessageType::SERVER_WRITE_CHUNK; }

    DFSMessageType getType() const override { return type_; }

    template<class Archive>
    void serialize(Archive& ar, const unsigned int version) {
        ar & boost::serialization::base_object<DFSMessage>(*this);
        ar & content_;
        (void)version;
    }

    std::string content_;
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

inline std::string serialize_message(const DFSMessage& message) {
    std::ostringstream oss;
    boost::archive::text_oarchive oa(oss);
    oa << message;
    return oss.str();
}

BOOST_CLASS_EXPORT(ClientWriteStartMessage)
BOOST_CLASS_EXPORT(ClientWriteChunkMessage)
BOOST_CLASS_EXPORT(ClientWriteEndMessage)
BOOST_CLASS_EXPORT(ClientWriteAckMessage)
BOOST_CLASS_EXPORT(ServerWriteStartMessage)
BOOST_CLASS_EXPORT(ServerWriteChunkMessage)
BOOST_CLASS_EXPORT(ServerWriteEndMessage)
BOOST_CLASS_EXPORT(ServerWriteAckMessage)

#endif // DFS_MESSAGE_HPP