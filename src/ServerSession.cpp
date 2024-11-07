#include "ServerSession.hpp"

// %%% Message Handler - Read %%%


// %%% Message Handler - Read %%%

// %%% Read %%%
void ServerSession::send_server_read(std::shared_ptr<boost::asio::ip::tcp::socket> route_socket) {
    DFSMessage message(SERVER_READ, hydfs_file_name_);
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error sending read message: " << ec.message() << std::endl;
            }
        });
}



// %%% Common %%% 

void ServerSession::process_message(const char* data, std::size_t length, std::shared_ptr<tcp::socket> socket) {
    std::string serialized_data(data, length);
    std::istringstream iss(serialized_data);
    boost::archive::text_iarchive ia(iss);
    DFSMessage message;
    ia >> message;
    std::cout << "Received message of type: " << get_message_type(message.type) << std::endl;
    std::cout << "Received data: " << message.content << std::endl;
    dispatcher_.dispatch(message, socket);
}


void ServerSession::wait_for_server(std::shared_ptr<tcp::socket> route_socket) {
    auto self(shared_from_this());
    std::shared_ptr<boost::asio::streambuf> streambuf = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read(*route_socket, *streambuf, boost::asio::transfer_at_least(1), 
        [this, self, streambuf, route_socket](const boost::system::error_code& ec, std::size_t bytes_transferred) {
            if (!ec) {
                std::istream is(streambuf.get());
                if (!is) {
                    std::cerr << "Error: input stream is not in a good state." << std::endl;
                    return;
                }
                std::string request(bytes_transferred, '\0');
                is.read(&request[0], bytes_transferred);
                if (is.fail()) {
                    std::cerr << "Error: failed to read from input stream." << std::endl;
                    return;
                }
                
                process_message(request.c_str(), request.size(), route_socket);
            } else {
                std::cerr << "Error reading from client: " << ec.message() << std::endl;
            }
        }
    );
}