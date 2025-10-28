/*
g++ server_test.cpp -o ./bin/server_test -std=c++17 -pthread
./bin/server_test
*/
#include "server.h"
#include <iostream>
#include <thread>
#include <chrono>

int main()
{
    EpollServer server("127.0.0.1", 8888);

    server.setOnConnection([](int fd)
                           { cout << "[Server] New connection accepted, fd=" << fd << endl; });

    server.setOnMessage([](int fd, const std::string &msg)
                        {
    std::cout << "[Server] recv(" << fd << "): " << msg << std::endl;

    // 构造一个最小 HTTP 响应
    const std::string body = "Hello, World!";
    std::string resp;
    resp += "HTTP/1.1 200 OK\r\n";
    resp += "Content-Type: text/plain\r\n";
    resp += "Content-Length: " + std::to_string(body.size()) + "\r\n";
    resp += "Connection: keep-alive\r\n";
    resp += "\r\n";
    resp += body;

    // 注意：send 可能无法一次发完，为简短示例这里直接调用一次 send
    ssize_t n = send(fd, resp.data(), resp.size(), 0);
    if (n < 0) {
        perror("send");
    } });

    server.setOnDisconnect([](int fd)
                           { cout << "[Server] Client disconnected, fd=" << fd << endl; });

    cout << "[Server] Testing handleClientData1 (multi-threaded IO)\n";
    server.start();
    return 0;
}
