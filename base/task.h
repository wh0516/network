#ifndef TASK_H
#define TASK_H

#include <functional>
#include <iostream>
#include <string>
using namespace std;

class task
{
public:
    task(string name) : taskName(name)
    {
        taskNum++;
    }

    template <typename Func, typename... Args>
    void createTask(Func &&f, Args &&...args)
    {
        taskHandler = bind(forward<Func>(f), forward<Args>(args)...);
    }

    void run()
    {
        if (taskHandler)
        {
            taskHandler();
        }
    }

    int tasknum()
    {
        return taskNum;
    }

private:
    using Handler = function<void()>;

    static int taskNum;
    string taskName;
    Handler taskHandler;
};

int task::taskNum = 0;

#endif
