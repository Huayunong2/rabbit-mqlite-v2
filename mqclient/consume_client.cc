#include "mq_connection.hpp"

int main(int argc, char *argv[])
{
    std::string queue = "example_queue";
    bool dead = false, ack_dead = false, named = false;
    for (int i = 1; i < argc; ++i)
    {
        const std::string value = argv[i];
        if (value == "--dead")
            dead = true;
        else if (value == "--ack-dead")
            dead = ack_dead = true;
        else if (!named && !value.empty() && value.front() != '-')
        {
            queue = value;
            named = true;
        }
        else
        {
            std::cerr << "用法: " << argv[0] << " [队列名] [--dead | --ack-dead]\n";
            return 2;
        }
    }

    try
    {
        auto worker = std::make_shared<MQ::AsyncWorker>();
        MQ::Connection conn("127.0.0.1", 8889, worker);
        auto channel = conn.openChannel();
        if (!channel)
            throw std::runtime_error("打开信道失败");
        std::weak_ptr<MQ::Channel> weak = channel;
        auto callback = [weak, dead, ack_dead](const std::string &, const MQ::BasicProperties *props,
                                              const std::string &body) {
            if (dead)
                std::cout << "id=" << props->id() << " failures=" << props->failed_deliveries()
                          << " reason=" << MQ::DeadReason_Name(props->dead_reason()) << ' ';
            std::cout << body << std::endl;
            if (std::cout && (!dead || ack_dead))
                if (auto ch = weak.lock())
                    if (!ch->basicAck(*props))
                        std::cerr << "确认失败: " << props->id() << '\n';
        };
        const auto tag = MQ::UUIDHelper::uuid();
        const bool subscribed = dead ? channel->consumeDeadLetters(tag, queue, callback)
                                     : channel->basicConsume(tag, queue, false, callback);
        if (!subscribed)
            throw std::runtime_error("订阅失败，请先声明队列");
        std::cout << "正在查看 " << queue << (dead ? " 的死信" : " 的消息")
                  << (dead && !ack_dead ? "（不自动确认）" : "") << "，按回车退出。\n";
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
