/*
g++ multi_reactor_reuseport_test.cpp -o ./bin/multi_reactor_reuseport_test -std=c++17 -pthread
./bin/multi_reactor_reuseport_test
*/

#include "multi_reactor_server.h"
#include <iostream>
#include <string>
#include <thread>

int main()
{
    // 创建多 Reactor 服务器
    // 参数: IP、端口、Reactor 数量（可省略使用硬件线程数）
    MultiReactorServer server("127.0.0.1", 8888, 2);

    // 连接建立回调
    server.setOnConnection([](int fd)
                           { std::cout << "[Server] New connection accepted, fd=" << fd << std::endl; });

    // 收到消息回调
    server.setOnMessage([](int fd, const std::string &msg)
                        {
        std::cout << "[Server] recv(" << fd << "): " << msg << std::endl;

        // 简单 HTTP 响应
        const std::string body = "Hello, MultiReactor!";
        std::string resp;
        resp += "HTTP/1.1 200 OK\r\n";
        resp += "Content-Type: text/plain\r\n";
        resp += "Content-Length: " + std::to_string(body.size()) + "\r\n";
        resp += "Connection: keep-alive\r\n";
        resp += "\r\n";
        resp += body;

        // 非阻塞 socket 可能 send 不完（EAGAIN），此处仅示例
        ssize_t n = send(fd, resp.data(), resp.size(), 0);
        if (n < 0)
            perror("send"); });

    // 客户端断开回调
    server.setOnDisconnect([](int fd)
                           { std::cout << "[Server] Client disconnected, fd=" << fd << std::endl; });

    // 启动服务器
    if (!server.start())
    {
        std::cerr << "[ERROR] Failed to start MultiReactorServer\n";
        return 1;
    }

    std::cout << "[Server] MultiReactorServer is running on 127.0.0.1:8888\n";
    std::cout << "[Server] Press ENTER to stop server...\n";

    // 阻塞等待输入
    std::string dummy;
    std::getline(std::cin, dummy);

    std::cout << "[Server] Stopping...\n";
    server.stop();
    std::cout << "[Server] Stopped.\n";

    return 0;
}
