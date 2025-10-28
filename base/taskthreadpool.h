#ifndef TASKTHREADPOOL_H
#define TASKTHREADPOOL_H

#include "taskthread.h"
#include <queue>
#include <vector>
#include <memory>
#include <iostream>
#include <algorithm>
#include <immintrin.h>

enum class RejectPolicy
{
    Abort,        // 抛异常
    Discard,      // 丢弃新任务
    DiscardOldest // 丢弃最旧任务
};

class TaskThreadPool
{
public:
    explicit TaskThreadPool(size_t threadNum, size_t maxThreads, size_t maxQueueSize = 100, RejectPolicy policy = RejectPolicy::Discard)
        : threadNum(threadNum), maxQueueSize_(maxQueueSize), maxThreads_(maxThreads),
          rejectPolicy_(policy), stopFlag_(false)
    {
    }

    ~TaskThreadPool()
    {
        if (!stopFlag_.load())
            stop();
    }
    void createWorker(int num, bool wait_thread_started = false)
    {
        for (size_t i = 0; i < num; ++i)
        {
            auto worker = make_shared<TaskThread>("Worker" + to_string(workerCounter_++));

            {
                lock_guard<mutex> wlk(workersMutex_);
                workers_.push_back(worker);
            }

            worker->setTask([this]()
                            {
            while (!stopFlag_.load())
            {
                shared_ptr<task> tsk = nullptr;

                {
                    unique_lock<mutex> lk(queueMutex_);

                    // 自旋忙等，避免反复唤醒睡眠
                    bool gotTask = false;
                    for (int i = 0; i < 500; i++){
                        if(!taskQueue_.empty()){
                            gotTask = true;
                            break;
                        }
                        lk.unlock();
#if defined(__x86_64__) || defined(_M_X64)
                        _mm_pause();
#else
                        this_thread::yield();
#endif
                        lk.lock();
                    }
                    if(!gotTask)
                        cv_.wait(lk, [this]{ return stopFlag_.load() || !taskQueue_.empty(); });

                    if (stopFlag_.load() && taskQueue_.empty())
                        return;

                    if (!taskQueue_.empty()) {
                        tsk = taskQueue_.front();
                        taskQueue_.pop();
                    }
                }

                if (tsk) tsk->run();
            } });

            worker->start(wait_thread_started);

            cout << "[INFO] Started worker: " << workerCounter_.load()
                 << ", tid=" << worker->tid() << endl;
        }
    }
    // 启动线程池
    void start(bool wait_thread_started = false)
    {
        workers_.clear();
        stopFlag_ = false;

        createWorker(threadNum, wait_thread_started);
    }

    template <typename Func, typename... Args>
    void submit(Func &&f, Args &&...args)
    {
        auto tsk = make_shared<task>("Task" + to_string(taskCounter_++));
        tsk->createTask(forward<Func>(f), forward<Args>(args)...);

        size_t createNum = 0;
        bool wakeOne = false;
        bool wakeAll = false;
        size_t qSize = 0;
        {
            lock_guard<mutex> lk(queueMutex_);
            if (stopFlag_.load())
                return;

            // 当队列已满时考虑扩容或拒绝任务
            if (taskQueue_.size() >= maxQueueSize_)
            {
                if (threadNum < maxThreads_)
                {
                    auto now = chrono::steady_clock::now();
                    if (now - lastScaleTime_ >= chrono::seconds(5))
                    {
                        size_t addThreads = max<size_t>(1, threadNum / 2);
                        size_t target = min(threadNum + addThreads, maxThreads_);
                        createNum = target - threadNum;
                        threadNum = target;
                        lastScaleTime_ = now;
                    }
                }

                // 如果不能扩容，执行拒绝策略
                if (taskQueue_.size() >= maxQueueSize_ && createNum == 0)
                {
                    switch (rejectPolicy_)
                    {
                    case RejectPolicy::Abort:
                        throw runtime_error("Task rejected: queue is full");
                    case RejectPolicy::Discard:
                        return;
                    case RejectPolicy::DiscardOldest:
                        if (!taskQueue_.empty())
                            taskQueue_.pop();
                        break;
                    }
                }
            }

            taskQueue_.push(tsk);
            qSize = taskQueue_.size();
            // 唤醒策略：
            // ① 队列从空变非空
            // ② 队列达到 30% 容量阈值时，再额外唤醒一个线程
            if (qSize == 1 || (qSize >= (maxQueueSize_ * 3 / 10)))
                wakeOne = true;
            else if (qSize >= (maxQueueSize_ * 9 / 10))
                wakeAll = true;
        }

        if (createNum > 0)
        {
            createWorker(createNum);
            cout << "[INFO] Thread pool scaled up to " << threadNum
                 << " threads (triggered by queue full)\n";
        }

        if (wakeAll)
            cv_.notify_all();
        else if (wakeOne)
            cv_.notify_one();
    }

    void stop()
    {
        if (stopFlag_.load())
        {
            return;
        }
        stopFlag_ = true;
        cv_.notify_all();

        {
            lock_guard<mutex> wlk(workersMutex_);
            for (auto &w : workers_)
            {
                w->stop();
                w->destroy();
            }
        }

        workers_.clear();
        cout << "[INFO] Thread pool stopped.\n";
    }

    size_t threadnum() const
    {
        return threadNum;
    }

private:
    size_t maxQueueSize_;
    RejectPolicy rejectPolicy_;
    vector<shared_ptr<TaskThread>> workers_;
    queue<shared_ptr<task>> taskQueue_;
    mutex queueMutex_;
    mutex workersMutex_;
    condition_variable cv_;
    atomic<bool> stopFlag_;
    atomic<int> taskCounter_{0};
    atomic<int> workerCounter_{0};
    size_t threadNum;
    size_t maxThreads_;
    chrono::steady_clock::time_point lastScaleTime_ = chrono::steady_clock::now();
};

#endif
