#ifndef __M_WORKER_H__
#define __M_WORKER_H__
#include "../mqcommon/mq_threadpool.hpp"
#include <muduo/net/EventLoopThread.h>

namespace MQ
{
    class AsyncWorker
    {
    public:
        using ptr = std::shared_ptr<AsyncWorker>;

        AsyncWorker() : _loop(_loopthread.startLoop()) {}

        muduo::net::EventLoop *loop() const { return _loop; }

    private:
        muduo::net::EventLoopThread _loopthread;
        muduo::net::EventLoop *const _loop;

    public:
        threadpool pool;
    };
}

#endif
