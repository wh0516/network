// multi_reactor_server.h
#ifndef MULTI_REACTOR_SERVER_H
#define MULTI_REACTOR_SERVER_H

#include <sys/epoll.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <string>
#include <unordered_set>
#include "taskthreadpool.h"

using namespace std;

class SubReactor
{
public:
    using MessageCallback = function<void(int, const string &)>;
    using DisconnectCallback = function<void(int)>;

    SubReactor(MessageCallback onMessage, DisconnectCallback onDisconnect)
        : onMessage_(move(onMessage)), onDisconnect_(move(onDisconnect)), stop_(false)
    {
        epfd_ = epoll_create1(0);
        if (epfd_ < 0)
            perror("epoll_create1 sub");
    }

    ~SubReactor()
    {
        stop();
        if (epfd_ >= 0)
            close(epfd_);
    }

    void start()
    {
        worker_ = thread([this]
                         { loop(); });
    }

    void stop()
    {
        stop_.store(true);
        if (worker_.joinable())
            worker_.join();
    }

    bool addFd(int fd)
    {
        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLET;
        ev.data.fd = fd;
        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0)
        {
            perror("epoll_ctl ADD in subreactor");
            return false;
        }
        {
            lock_guard<mutex> lk(clientsMutex_);
            clients_.insert(fd);
        }
        return true;
    }

    void removeFd(int fd)
    {
        epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
        {
            lock_guard<mutex> lk(clientsMutex_);
            clients_.erase(fd);
        }
        close(fd);
        if (onDisconnect_)
            onDisconnect_(fd);
    }

    void setThreadPool(shared_ptr<TaskThreadPool> pool)
    {
        threadPool_ = pool;
    }

private:
    void loop()
    {
        const int MAX_EVENTS = 1024;
        vector<epoll_event> events(MAX_EVENTS);

        while (!stop_.load())
        {
            int n = epoll_wait(epfd_, events.data(), MAX_EVENTS, 1000);
            if (n < 0)
            {
                if (errno == EINTR)
                    continue;
                perror("epoll_wait sub");
                break;
            }
            for (int i = 0; i < n; ++i)
            {
                int fd = events[i].data.fd;
                uint32_t ev = events[i].events;

                if (ev & (EPOLLHUP | EPOLLERR))
                {
                    removeFd(fd);
                    continue;
                }
                if (ev & EPOLLIN)
                {
                    char buffer[4096];
                    while (true)
                    {
                        ssize_t bytes = recv(fd, buffer, sizeof(buffer), 0);
                        if (bytes > 0)
                        {
                            string msg(buffer, bytes);
                            if (threadPool_)
                            {
                                auto pool = threadPool_;
                                int client_fd = fd;
                                threadPool_->submit([this, client_fd, msg = std::move(msg)]()
                                                    {
                                    if (onMessage_) onMessage_(client_fd, msg); });
                            }
                            else
                            {
                                if (onMessage_)
                                    onMessage_(fd, string(buffer, bytes));
                            }
                            continue;
                        }
                        else if (bytes == 0)
                        {
                            removeFd(fd);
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
                                perror("recv in sub");
                                removeFd(fd);
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

private:
    int epfd_{-1};
    thread worker_;
    atomic<bool> stop_;
    mutex clientsMutex_;
    unordered_set<int> clients_;
    MessageCallback onMessage_;
    DisconnectCallback onDisconnect_;
    shared_ptr<TaskThreadPool> threadPool_;
};

class MultiReactorServer
{
public:
    using ConnectionCallback = function<void(int)>;
    using MessageCallback = function<void(int, const string &)>;
    using DisconnectCallback = function<void(int)>;

    MultiReactorServer(const string &ip, int port, int reactorCount = 0, size_t poolInit = 6, size_t poolMax = 12)
        : ip_(ip), port_(port), listen_fd_(-1), stop_(false)
    {
        if (reactorCount <= 0)
            reactorCount = thread::hardware_concurrency() ? (int)thread::hardware_concurrency() : 4;
        reactor_count_ = reactorCount;
        threadPool_ = make_shared<TaskThreadPool>(poolInit, poolMax);
    }

    ~MultiReactorServer()
    {
        stop();
    }

    void setOnConnection(ConnectionCallback cb) { onConnection_ = move(cb); }
    void setOnMessage(MessageCallback cb) { onMessage_ = move(cb); }
    void setOnDisconnect(DisconnectCallback cb) { onDisconnect_ = move(cb); }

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

        reactors_.reserve(reactor_count_);
        for (int i = 0; i < reactor_count_; ++i)
        {
            auto sub = make_shared<SubReactor>(onMessage_, onDisconnect_);
            sub->setThreadPool(threadPool_);
            reactors_.push_back(sub);
            sub->start();
        }

        threadPool_->start();

        acceptThread_ = thread([this]
                               { acceptLoop(); });

        cout << "[INFO] MultiReactorServer started on " << ip_ << ":" << port_
             << " with " << reactor_count_ << " subreactors.\n";
        return true;
    }

    void stop()
    {
        if (stop_.exchange(true))
            return;

        if (acceptThread_.joinable())
            acceptThread_.join();

        for (auto &r : reactors_)
            r->stop();

        if (threadPool_)
            threadPool_->stop();

        if (listen_fd_ >= 0)
            close(listen_fd_);
        cout << "[INFO] MultiReactorServer stopped.\n";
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

    void acceptLoop()
    {
        int next = 0;
        while (!stop_.load())
        {
            sockaddr_in client_addr{};
            socklen_t client_len = sizeof(client_addr);
            int client_fd = accept(listen_fd_, (sockaddr *)&client_addr, &client_len);
            if (client_fd < 0)
            {
                if (errno == EAGAIN || errno == EWOULDBLOCK)
                {
                    this_thread::sleep_for(chrono::milliseconds(1));
                    continue;
                }
                if (errno == EINTR)
                    continue;
                perror("accept");
                continue;
            }

            setNonBlocking(client_fd);
            auto &sub = reactors_[next];
            if (!sub->addFd(client_fd))
            {
                close(client_fd);
            }
            else
            {
                if (onConnection_)
                    onConnection_(client_fd);
            }
            next = (next + 1) % reactors_.size();
        }
    }

private:
    string ip_;
    int port_;
    int listen_fd_;
    vector<shared_ptr<SubReactor>> reactors_;
    int reactor_count_;
    shared_ptr<TaskThreadPool> threadPool_;
    thread acceptThread_;
    atomic<bool> stop_;
    ConnectionCallback onConnection_;
    MessageCallback onMessage_;
    DisconnectCallback onDisconnect_;
};

#endif // MULTI_REACTOR_SERVER_H
