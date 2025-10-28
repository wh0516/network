/*
g++ multi_reactor_server_test.cpp -o ./bin/multi_reactor_server_test -std=c++17 -pthread
./bin/multi_reactor_server_test
*/
#include "multi_reactor_server.h"
#include <iostream>
#include <string>
#include <thread>

int main()
{
    // 使用默认 reactorCount（hardware_concurrency）和线程池参数
    MultiReactorServer server("127.0.0.1", 8888, 2);

    server.setOnConnection([](int fd)
                           { std::cout << "[Server] New connection accepted, fd=" << fd << std::endl; });

    server.setOnMessage([](int fd, const std::string &msg)
                        {
        // 简单打印收到的数据（可非常短）
        std::cout << "[Server] recv(" << fd << "): " << msg << std::endl;

        // 构造最小 HTTP 响应（keep-alive）
        const std::string body = "Hello, MultiReactor!";
        std::string resp;
        resp += "HTTP/1.1 200 OK\r\n";
        resp += "Content-Type: text/plain\r\n";
        resp += "Content-Length: " + std::to_string(body.size()) + "\r\n";
        resp += "Connection: keep-alive\r\n";
        resp += "\r\n";
        resp += body;

        // 注意：subreactor 的 socket 是非阻塞的，send 可能返回 EAGAIN。
        // 这里为了示例简单直接调用 send 一次（生产环境应有发送缓冲和 EPOLLOUT 处理）。
        ssize_t n = send(fd, resp.data(), resp.size(), 0);
        if (n < 0) {
            perror("send");
        } });

    server.setOnDisconnect([](int fd)
                           { std::cout << "[Server] Client disconnected, fd=" << fd << std::endl; });

    if (!server.start())
    {
        std::cerr << "[ERROR] Failed to start MultiReactorServer\n";
        return 1;
    }

    std::cout << "[Server] MultiReactorServer is running on 127.0.0.1:8888\n";
    std::cout << "[Server] Press ENTER to stop server...\n";

    // 主线程阻塞等待用户回车，然后调用 stop()
    std::string dummy;
    std::getline(std::cin, dummy);

    std::cout << "[Server] Stopping...\n";
    server.stop();
    std::cout << "[Server] Stopped.\n";
    return 0;
}