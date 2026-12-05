#include "mq_connection.hpp"
#include <muduo/base/Logging.h>

int main(int argc, char **argv)
{
    if (argc < 2 || argc > 4)
    {
        std::cerr << "用法: " << argv[0] << " 队列名 [端口 [地址]]\n";
        return 2;
    }
    muduo::Logger::setLogLevel(muduo::Logger::WARN);
    try
    {
        size_t end = 0;
        const std::string port_text = argc > 2 ? argv[2] : "8889";
        const int port = std::stoi(port_text, &end);
        if (end != port_text.size() || port < 1 || port > 65535)
            throw std::invalid_argument("端口不在有效范围内");
        auto worker = std::make_shared<MQ::AsyncWorker>();
        MQ::Connection conn(argc > 3 ? argv[3] : "127.0.0.1", port, worker);
        auto channel = conn.openChannel();
        MQ::QueueStats stats;
        if (!channel || !channel->queueStats(argv[1], stats))
            throw std::runtime_error("无法取得队列状态");
        std::cout << "ready=" << stats.ready() << '\n'
                  << "unacked=" << stats.unacked() << '\n'
                  << "writing=" << stats.writing() << '\n'
                  << "body_bytes=" << stats.body_bytes() << '\n'
                  << "redeliveries=" << stats.redeliveries() << '\n'
                  << "max_messages=" << stats.max_messages() << '\n'
                  << "max_body_bytes=" << stats.max_body_bytes() << '\n'
                  << "retry_pending=" << stats.retry_pending() << '\n'
                  << "dead_ready=" << stats.dead_ready() << '\n'
                  << "dead_unacked=" << stats.dead_unacked() << '\n'
                  << "dead_lettered=" << stats.dead_lettered() << '\n'
                  << "max_attempts=" << stats.max_attempts() << '\n';
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
