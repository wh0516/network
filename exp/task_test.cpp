/*
    g++ task_test.cpp -o ./bin/task_test -std=c++17
    ./bin/task_test
*/
#include "task.h"
#include <iostream>
#include <string>
using namespace std;

void hello()
{
    cout << "Hello, world!" << endl;
}

void printMsg(const string &msg)
{
    cout << "Message: " << msg << endl;
}

void add(int a, int b)
{
    cout << a << " + " << b << " = " << (a + b) << endl;
}

class Foo
{
public:
    void show(const string &name, int age)
    {
        cout << "Name: " << name << ", Age: " << age << endl;
    }
};

int main()
{
    cout << "========= Task Test =========" << endl;

    task t1("noArgTask");
    t1.createTask(hello);
    t1.run();
    cout << t1.tasknum() << endl;
    cout << endl;

    task t2("oneArgTask");
    t2.createTask(printMsg, "Testing createTask()");
    t2.run();
    cout << t2.tasknum() << endl;
    cout << endl;

    task t3("multiArgTask");
    t3.createTask(add, 7, 9);
    t3.run();
    cout << t3.tasknum() << endl;
    cout << endl;

    task t4("lambdaTask");
    t4.createTask([](int x, int y)
                  { cout << "Lambda: " << x << " * " << y << " = " << x * y << endl; }, 6, 7);
    t4.run();
    cout << t4.tasknum() << endl;
    cout << endl;

    Foo foo;
    task t5("memberTask");
    t5.createTask(&Foo::show, &foo, "Alice", 25);
    t5.run();
    cout << t5.tasknum() << endl;
    cout << endl;

    cout << "========= Test Finished =========" << endl;
    return 0;
}
