// multi_reactor_reuseport.h
#ifndef MULTI_REACTOR_REUSEPORT_H
#define MULTI_REACTOR_REUSEPORT_H

#include <sys/epoll.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <string>
#include <unordered_set>
#include <signal.h>
#include "taskthreadpool.h"

using namespace std;

static inline void setNonBlocking(int fd)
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

class SubReactor
{
public:
    using MessageCallback = function<void(int, const string &)>;
    using DisconnectCallback = function<void(int)>;

    SubReactor(const string &ip, int port,
               MessageCallback onMessage, DisconnectCallback onDisconnect,
               shared_ptr<TaskThreadPool> pool)
        : ip_(ip), port_(port), onMessage_(move(onMessage)), onDisconnect_(move(onDisconnect)),
          threadPool_(pool), stop_(false), listen_fd_(-1), epfd_(-1)
    {
    }

    ~SubReactor()
    {
        stop();
    }

    bool start()
    {
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0)
        {
            perror("socket");
            return false;
        }

        int opt = 1;
        if (setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0)
        {
            perror("setsockopt SO_REUSEADDR");
        }

#ifdef SO_REUSEPORT
        if (setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) < 0)
        {
            perror("setsockopt SO_REUSEPORT");
        }
#endif
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port_);
        if (inet_pton(AF_INET, ip_.c_str(), &addr.sin_addr) != 1)
        {
            perror("inet_pton");
            close(listen_fd_);
            listen_fd_ = -1;
            return false;
        }

        if (bind(listen_fd_, (sockaddr *)&addr, sizeof(addr)) < 0)
        {
            perror("bind");
            close(listen_fd_);
            listen_fd_ = -1;
            return false;
        }

        if (listen(listen_fd_, SOMAXCONN) < 0)
        {
            perror("listen");
            close(listen_fd_);
            listen_fd_ = -1;
            return false;
        }

        setNonBlocking(listen_fd_);

        epfd_ = epoll_create1(0);
        if (epfd_ < 0)
        {
            perror("epoll_create1");
            close(listen_fd_);
            listen_fd_ = -1;
            return false;
        }

        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = listen_fd_;
        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, listen_fd_, &ev) < 0)
        {
            perror("epoll_ctl add listen_fd");
            close(listen_fd_);
            close(epfd_);
            listen_fd_ = -1;
            epfd_ = -1;
            return false;
        }

        worker_ = thread([this]()
                         { this->loop(); });

        return true;
    }

    void stop()
    {
        if (stop_.exchange(true))
            return;

        if (worker_.joinable())
            worker_.join();

        {
            lock_guard<mutex> lk(clientsMutex_);
            for (int fd : clients_)
            {
                epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
                close(fd);
            }
            clients_.clear();
        }

        if (listen_fd_ >= 0)
        {
            close(listen_fd_);
            listen_fd_ = -1;
        }
        if (epfd_ >= 0)
        {
            close(epfd_);
            epfd_ = -1;
        }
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
                perror("epoll_wait");
                break;
            }
            if (n == 0)
                continue;

            for (int i = 0; i < n; ++i)
            {
                int fd = events[i].data.fd;
                uint32_t ev = events[i].events;

                if (fd == listen_fd_)
                {
                    while (true)
                    {
                        sockaddr_in cli{};
                        socklen_t len = sizeof(cli);
                        int client_fd = accept(listen_fd_, (sockaddr *)&cli, &len);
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

                        epoll_event cev{};
                        cev.events = EPOLLIN | EPOLLET;
                        cev.data.fd = client_fd;
                        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, client_fd, &cev) < 0)
                        {
                            perror("epoll_ctl add client");
                            close(client_fd);
                            continue;
                        }

                        {
                            lock_guard<mutex> lk(clientsMutex_);
                            clients_.insert(client_fd);
                        }
                    }
                }
                else
                {
                    if (ev & (EPOLLHUP | EPOLLERR))
                    {
                        removeClient(fd);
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
                                    pool->submit([this, client_fd, msg = std::move(msg)]()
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
                                removeClient(fd);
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
                                    removeClient(fd);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    void removeClient(int fd)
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

private:
    string ip_;
    int port_;
    MessageCallback onMessage_;
    DisconnectCallback onDisconnect_;
    shared_ptr<TaskThreadPool> threadPool_;

    atomic<bool> stop_;
    int listen_fd_;
    int epfd_;
    thread worker_;

    mutex clientsMutex_;
    unordered_set<int> clients_;
};

class MultiReactorServer
{
public:
    using ConnectionCallback = function<void(int)>;
    using MessageCallback = function<void(int, const string &)>;
    using DisconnectCallback = function<void(int)>;

    MultiReactorServer(const string &ip, int port, int reactorCount = 0, size_t poolInit = 6, size_t poolMax = 12)
        : ip_(ip), port_(port), stop_(false)
    {
        if (reactorCount <= 0)
            reactorCount = thread::hardware_concurrency() ? (int)thread::hardware_concurrency() : 4;
        reactor_count_ = reactorCount;
        poolInit_ = poolInit;
        poolMax_ = poolMax;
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
        signal(SIGPIPE, SIG_IGN);

        threadPool_ = make_shared<TaskThreadPool>(poolInit_, poolMax_);
        threadPool_->start();

        reactors_.reserve(reactor_count_);
        for (int i = 0; i < reactor_count_; ++i)
        {
            auto sub = make_shared<SubReactor>(ip_, port_, [this](int fd, const string &msg)
                                               {
                                                   if (onMessage_) onMessage_(fd, msg); }, [this](int fd)
                                               {
                                                   if (onDisconnect_) onDisconnect_(fd); }, threadPool_);
            if (!sub->start())
            {
                cerr << "[ERROR] SubReactor start failed at index " << i << endl;
                for (auto &r : reactors_)
                    r->stop();
                reactors_.clear();
                threadPool_->stop();
                return false;
            }
            reactors_.push_back(sub);
        }

        cout << "[INFO] MultiReactorServer (SO_REUSEPORT) started on " << ip_ << ":" << port_
             << " with " << reactor_count_ << " reactors.\n";
        stop_ = false;
        return true;
    }

    void stop()
    {
        if (stop_.exchange(true))
            return;

        for (auto &r : reactors_)
            r->stop();
        reactors_.clear();

        if (threadPool_)
        {
            threadPool_->stop();
            threadPool_.reset();
        }

        cout << "[INFO] MultiReactorServer stopped.\n";
    }

private:
    string ip_;
    int port_;
    int reactor_count_;
    size_t poolInit_;
    size_t poolMax_;
    vector<shared_ptr<SubReactor>> reactors_;
    shared_ptr<TaskThreadPool> threadPool_;
    ConnectionCallback onConnection_;
    MessageCallback onMessage_;
    DisconnectCallback onDisconnect_;
    atomic<bool> stop_;
};

#endif // MULTI_REACTOR_REUSEPORT_H
