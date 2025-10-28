/*
编译与运行：
g++ taskthreadpool_test.cpp -o ./bin/taskthreadpool_test -std=c++17 -pthread
./bin/taskthreadpool_test
*/

#include "taskthreadpool.h"
#include <iostream>
#include <thread>
#include <chrono>

using namespace std;

mutex cout_mutex;

void printMsg(const string &msg, int id)
{
    {
        lock_guard<mutex> lk(cout_mutex);
        cout << "[Task] Start " << msg << " #" << id
             << " | Thread ID: " << this_thread::get_id() << endl;
    }

    this_thread::sleep_for(chrono::milliseconds(500));

    {
        lock_guard<mutex> lk(cout_mutex);
        cout << "[Task] End " << msg << " #" << id
             << " | Thread ID: " << this_thread::get_id() << endl;
    }
}

void heavyTask(int id)
{
    {
        lock_guard<mutex> lk(cout_mutex);
        cout << "[HeavyTask] #" << id << " running, Thread ID: "
             << this_thread::get_id() << endl;
    }
    this_thread::sleep_for(chrono::seconds(2));
}

int main()
{
    cout << "========== [Main] Starting Thread Pool ==========" << endl;

    // 初始化：3个工作线程，最大线程数10，最大队列20，拒绝策略为丢弃最旧任务
    TaskThreadPool pool(3, 10, 20, RejectPolicy::DiscardOldest);
    pool.start(true);

    cout << "\n[Main] Submitting 10 normal tasks..." << endl;
    for (int i = 1; i <= 10; ++i)
        pool.submit(printMsg, "Hello", i);

    this_thread::sleep_for(chrono::seconds(5));

    cout << "\n[Main] Submitting 50 heavy tasks to test scaling..." << endl;
    for (int i = 1; i <= 50; ++i)
        pool.submit(heavyTask, i);

    this_thread::sleep_for(chrono::seconds(3));
    cout << "[Main] Current threads: " << pool.threadnum() << endl;

    cout << "\n[Main] Submitting tasks to trigger queue overflow and rejection..." << endl;
    try
    {
        for (int i = 1; i <= 150; ++i)
            pool.submit(printMsg, "Overflow", i);
    }
    catch (const exception &e)
    {
        lock_guard<mutex> lk(cout_mutex);
        cout << "[EXCEPTION] " << e.what() << endl;
    }

    this_thread::sleep_for(chrono::seconds(10));
    cout << "\n========== [Main] Stopping Thread Pool ==========" << endl;
    pool.stop();

    cout << "========== [Main] Thread Pool Stopped ==========" << endl;
    return 0;
}
