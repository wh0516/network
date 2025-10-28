#ifndef TASKTHREAD_H
#define TASKTHREAD_H

#include "task.h"
#include <thread>
#include <atomic>
#include <mutex>
#include <condition_variable>

class TaskThread
{
public:
    // 任务状态枚举
    enum KStatus
    {
        kNull = 0,
        kInitialized = 1,
        kStarting = 2,
        kStarted = 3,
        kRunning = 4,
        kPause = 5,
        kStopping = 6,
        kStopped = 7,
        kDestroyed = 8,
    };

    explicit TaskThread(string name) : t(name), status_(kNull), stopFlag_(false), pauseFlag_(false) {}

    ~TaskThread()
    {
        destroy();
    }

    // 创建任务（支持任意参数）
    template <typename Func, typename... Args>
    void setTask(Func &&f, Args &&...args)
    {
        t.createTask(forward<Func>(f), forward<Args>(args)...);
        status_ = kInitialized;
    }

    void start(bool wait_thread_started = true)
    {
        if (status_ != kInitialized && status_ != kStopped)
            return;

        status_ = kStarting;
        stopFlag_ = false;
        pauseFlag_ = false;
        startedFlag_ = false;

        worker_ = thread(&TaskThread::run, this);
        status_ = kStarted;

        if (wait_thread_started)
        {
            unique_lock<mutex> lk(startMutex_);
            startCv_.wait(lk, [this]
                          { return startedFlag_.load(); });
        }
    }

    void pause()
    {
        if (status_ == kRunning)
        {
            pauseFlag_ = true;
            status_ = kPause;
        }
    }

    void resume()
    {
        if (status_ == kPause)
        {
            pauseFlag_ = false;
            cv_.notify_one();
            status_ = kRunning;
        }
    }

    void stop()
    {
        if (status_ == kRunning || status_ == kPause)
        {
            stopFlag_ = true;
            cv_.notify_one();
            status_ = kStopping;
            if (worker_.joinable())
                worker_.join();
            tid_ = thread::id();
            status_ = kStopped;
        }
    }

    void destroy()
    {
        if (status_ != kDestroyed)
        {
            stop();
            status_ = kDestroyed;
        }
    }

    KStatus status() const { return status_; }
    thread::id tid() const { return tid_; }

private:
    void run()
    {
        tid_ = this_thread::get_id();
        {
            lock_guard<mutex> lk(startMutex_);
            startedFlag_.store(true);
        }
        startCv_.notify_one();
        status_ = kRunning;

        if (!stopFlag_.load())
        {
            t.run();
        }

        status_ = kStopped;
        cout << "[INFO] Thread exiting (tid=" << tid_ << ")\n";
    }

private:
    task t;
    thread::id tid_;
    thread worker_;
    atomic<KStatus> status_;
    atomic<bool> stopFlag_;
    atomic<bool> pauseFlag_;
    mutex mtx_;
    condition_variable cv_;
    mutex startMutex_;
    condition_variable startCv_;
    atomic<bool> startedFlag_{false};
};

#endif
