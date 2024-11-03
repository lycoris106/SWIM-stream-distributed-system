#ifndef MESSAGE_DISPATCHER_HPP
#define MESSAGE_DISPATCHER_HPP

#include <functional>
#include <unordered_map>
#include "DFSMessage.hpp"

using boost::asio::ip::tcp;

class MessageDispatcher {
public:
    using Handler = std::function<void(const DFSMessage&, std::shared_ptr<tcp::socket> socket)>;

    void registerHandler(DFSMessageType type, Handler handler) {
        handlers_[type] = handler;
    }

    void dispatch(DFSMessage message, std::shared_ptr<tcp::socket> socket) const {
        auto it = handlers_.find(message.type);
        if (it != handlers_.end()) {
            it->second(message, socket);
        } else {
            std::cerr << "No handler registered for message type" << std::endl;
        }
    }

private:
    std::unordered_map<DFSMessageType, Handler> handlers_;
};

#endif // MESSAGE_DISPATCHER_HPP