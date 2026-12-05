#ifndef MQ_DISK_HPP
#define MQ_DISK_HPP

#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>

namespace MQ
{
    // 文件任务按提交顺序执行。主循环只提交，不等待磁盘。
    class DiskExecutor
    {
    public:
        DiskExecutor() : _thread([this] { run(); }) {}
        ~DiskExecutor() { stop(); }

        void stop()
        {
            {
                std::lock_guard<std::mutex> lock(_mutex);
                _stopping = true;
            }
            _changed.notify_one();
            if (_thread.joinable())
                _thread.join();
        }

        bool post(std::function<void()> job)
        {
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (_stopping || _jobs.size() >= 1024)
                    return false;
                _jobs.push_back(std::move(job));
            }
            _changed.notify_one();
            return true;
        }

    private:
        void run()
        {
            for (;;)
            {
                std::function<void()> job;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    _changed.wait(lock, [this] { return _stopping || !_jobs.empty(); });
                    if (_jobs.empty())
                        return;
                    job = std::move(_jobs.front());
                    _jobs.pop_front();
                }
                job();
            }
        }

        std::mutex _mutex;
        std::condition_variable _changed;
        std::deque<std::function<void()>> _jobs;
        bool _stopping = false;
        std::thread _thread;
    };
}

#endif
