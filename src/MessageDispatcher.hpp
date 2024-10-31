#ifndef MESSAGE_DISPATCHER_HPP
#define MESSAGE_DISPATCHER_HPP

#include <functional>
#include <unordered_map>
#include "DFSMessage.hpp"

class MessageDispatcher {
public:
    using Handler = std::function<void(const DFSMessage&)>;

    void registerHandler(DFSMessageType type, Handler handler) {
        handlers_[type] = handler;
    }

    void dispatch(const DFSMessage& message) const {
        auto it = handlers_.find(message.getType());
        if (it != handlers_.end()) {
            it->second(message);
        } else {
            std::cerr << "No handler registered for message type" << std::endl;
        }
    }

private:
    std::unordered_map<DFSMessageType, Handler> handlers_;
};

#endif // MESSAGE_DISPATCHER_HPP