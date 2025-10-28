#include "taskthread.h"
#include <iostream>
#include <thread>
#include <chrono>

using namespace std;

// 带参数任务
void printMessage(const string &msg, int count)
{
    for (int i = 1; i <= count; ++i)
    {
        cout << "[Task] " << msg << " #" << i << endl;
        this_thread::sleep_for(chrono::milliseconds(400));
    }
}

int main()
{
    TaskThread t("TestTask");

    cout << "==== 设置带参数任务 ====" << endl;
    t.setTask(printMessage, "Hello Task", 5);

    cout << "==== 启动线程 ====" << endl;
    t.start();

    this_thread::sleep_for(chrono::milliseconds(1000));
    cout << "==== 暂停线程 ====" << endl;
    t.pause();

    this_thread::sleep_for(chrono::seconds(2));
    cout << "==== 恢复线程 ====" << endl;
    t.resume();

    this_thread::sleep_for(chrono::seconds(2));
    cout << "==== 停止线程 ====" << endl;
    t.stop();

    cout << "Final Status: " << t.status() << endl;
    return 0;
}
