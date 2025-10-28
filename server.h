#ifndef EPOLL_SERVER_H
#define EPOLL_SERVER_H
#include <sys/epoll.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <string>
#include <fcntl.h>
#include <unordered_map>
#include <unordered_set>
#include <cstring>
#include "taskthreadpool.h"

#define MAX_EVENTS 1024
#define BUFFER_SIZE 4096

class EpollServer
{
public:
    using ConnectionCallback = function<void(int)>;
    using MessageCallback = function<void(int, const string &)>;
    using DisconnectCallback = function<void(int)>;

    EpollServer(const string &ip, int port)
        : listen_fd_(-1), epoll_fd_(-1), running_(false), ip_(ip), port_(port), threadPool_(make_unique<TaskThreadPool>(6, 12))
    {
    }

    ~EpollServer()
    {
        stop();
    }

    void setOnConnection(ConnectionCallback cb)
    {
        onConnection_ = move(cb);
    }

    void setOnMessage(MessageCallback cb)
    {
        onMessage_ = move(cb);
    }

    void setOnDisconnect(DisconnectCallback cb)
    {
        onDisconnect_ = move(cb);
    }

    bool start()
    {
        listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0)
        {
            perror("socket");
            return false;
        }

        int opt = 1;
        setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port_);
        addr.sin_addr.s_addr = inet_addr(ip_.c_str());

        if (bind(listen_fd_, (sockaddr *)&addr, sizeof(addr)) < 0)
        {
            perror("bind");
            return false;
        }

        if (listen(listen_fd_, SOMAXCONN) < 0)
        {
            perror("listen");
            return false;
        }

        setNonBlocking(listen_fd_);

        epoll_fd_ = epoll_create1(0);
        if (epoll_fd_ < 0)
        {
            perror("epoll_create1");
            return false;
        }
        threadPool_->start();
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.fd = listen_fd_;
        epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listen_fd_, &event);

        running_ = true;
        cout << "[INFO] Server started on " << ip_ << ":" << port_ << endl;

        epoll_event events[MAX_EVENTS];

        while (running_)
        {
            int n = epoll_wait(epoll_fd_, events, MAX_EVENTS, -1);
            if (n < 0)
            {
                if (errno == EINTR)
                    continue;
                perror("epoll_wait");
                break;
            }

            for (int i = 0; i < n; ++i)
            {
                int fd = events[i].data.fd;
                uint32_t ev = events[i].events;

                if (fd == listen_fd_)
                {
                    handleNewConnection();
                }
                else if (ev & (EPOLLHUP | EPOLLERR))
                {
                    removeClient(fd);
                }
                else if (ev & EPOLLIN)
                {
                    handleClientData(fd);
                }
            }
        }

        return true;
    }

    void stop()
    {
        if (!running_)
            return;
        running_ = false;
        if (threadPool_)
        {
            threadPool_->stop();
        }
        close(epoll_fd_);
        close(listen_fd_);
        cout << "[INFO] Server stopped." << endl;
    }

private:
    void setNonBlocking(int fd)
    {
        int flags = fcntl(fd, F_GETFL, 0);
        if (flags == -1)
        {
            perror("fcntl F_GETFL");
            return;
        }
        if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1)
        {
            perror("fcntl F_SETFL");
        }
    }

    void handleNewConnection()
    {
        while (true)
        {
            sockaddr_in client_addr{};
            socklen_t client_len = sizeof(client_addr);
            int client_fd = accept(listen_fd_, (sockaddr *)&client_addr, &client_len);
            if (client_fd < 0)
            {
                if (errno == EAGAIN || errno == EWOULDBLOCK)
                    break;
                if (errno == EINTR)
                    continue;
                perror("accept");
                break;
            }

            setNonBlocking(client_fd);
            {
                lock_guard<mutex> lk(clientsMutex_);
                clients_.insert(client_fd);
            }
            epoll_event event{};
            event.events = EPOLLIN | EPOLLET;
            event.data.fd = client_fd;
            if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, client_fd, &event) < 0)
            {
                perror("epoll_ctl ADD client_fd");
                close(client_fd);
                continue;
            }

            // cout << "[INFO] New client connected: " << inet_ntoa(client_addr.sin_addr)
            //      << ":" << ntohs(client_addr.sin_port)
            //      << " (fd=" << client_fd << ")" << endl;
            cout << "[INFO] Active clients: " << clients_.size() << endl;
            if (onConnection_)
            {
                onConnection_(client_fd);
            }
        }
    }

    void handleClientData1(int client_fd)
    {
        threadPool_->submit([this, client_fd]()
                            {
        char buffer[BUFFER_SIZE];
        while (true)
        {
            ssize_t bytes = recv(client_fd, buffer, sizeof(buffer), 0);
            if (bytes > 0)
            {
                 string msg(buffer, bytes);
                if (onMessage_) onMessage_(client_fd, msg);
                continue;
            }
            else if (bytes == 0)
            {
                removeClient(client_fd);
                break;
            }
            else
            {
                if (errno == EAGAIN || errno == EWOULDBLOCK)
                {
                    break;
                }
                else if (errno == EINTR)
                {
                    continue;
                }
                else
                {
                    perror("recv");
                    removeClient(client_fd);
                    break;
                }
            }
        } });
    }

    void handleClientData(int client_fd)
    {
        char buffer[BUFFER_SIZE];
        while (true)
        {
            ssize_t bytes = recv(client_fd, buffer, sizeof(buffer), 0);
            if (bytes > 0)
            {
                string msg(buffer, bytes);

                threadPool_->submit([this, client_fd, msg = move(msg)]
                                    {
                if (onMessage_)
                    onMessage_(client_fd, msg); });
                continue;
            }
            else if (bytes == 0)
            {
                removeClient(client_fd);
                break;
            }
            else
            {
                if (errno == EAGAIN || errno == EWOULDBLOCK)
                {
                    break;
                }
                else if (errno == EINTR)
                {
                    continue;
                }
                else
                {
                    perror("recv");
                    removeClient(client_fd);
                    break;
                }
            }
        }
    }

    void removeClient(int client_fd)
    {
        bool existed = false;
        {
            lock_guard<mutex> lk(clientsMutex_);
            auto it = clients_.find(client_fd);
            if (it != clients_.end())
            {
                clients_.erase(it);
                existed = true;
            }
        }
        if (!existed)
            return;

        epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, client_fd, nullptr);
        close(client_fd);
        cout << "[INFO] Client disconnected (fd=" << client_fd << ")" << endl;
        if (onDisconnect_)
            onDisconnect_(client_fd);
    }

private:
    int listen_fd_;
    int epoll_fd_;
    bool running_;
    string ip_;
    int port_;
    unique_ptr<TaskThreadPool> threadPool_;
    mutex clientsMutex_;
    unordered_set<int> clients_;
    ConnectionCallback onConnection_;
    MessageCallback onMessage_;
    DisconnectCallback onDisconnect_;
};
#endif