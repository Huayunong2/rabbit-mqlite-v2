#include "mq_connection.hpp"

int main(int argc, char *argv[])
{
    const std::string queue = argc == 2 ? argv[1] : "example_queue";
    if (argc > 2)
    {
        std::cerr << "用法: " << argv[0] << " [队列名]\n";
        return 1;
    }

    try
    {
        auto worker = std::make_shared<MQ::AsyncWorker>();
        MQ::Connection conn("127.0.0.1", 8889, worker);
        auto channel = conn.openChannel();
        if (!channel)
            throw std::runtime_error("打开信道失败");
        std::weak_ptr<MQ::Channel> weak = channel;
        if (!channel->basicConsume(MQ::UUIDHelper::uuid(), queue, false,
                [weak](const std::string &, const MQ::BasicProperties *props, const std::string &body) {
                    std::cout << body << std::endl;
                    if (auto ch = weak.lock())
                        if (!ch->basicAck(props->id()))
                            std::cerr << "确认失败: " << props->id() << '\n';
                }))
            throw std::runtime_error("订阅失败，请先声明队列");
        std::cout << "正在消费 " << queue << "，按回车退出。\n";
        std::string line;
        std::getline(std::cin, line);
        conn.closeChannel(channel);
    }
    catch (const std::exception &e)
    {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
