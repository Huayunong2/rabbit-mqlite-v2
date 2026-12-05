#include "mq_connection.hpp"

int main()
{
    try
    {
        auto worker = std::make_shared<MQ::AsyncWorker>();
        MQ::Connection conn("127.0.0.1", 8889, worker);
        auto channel = conn.openChannel();
        google::protobuf::Map<std::string, std::string> args;
        if (!channel ||
            !channel->declareExchange("example", MQ::TOPIC, true, false, args) ||
            !channel->declareQueue("example_queue", true, false, false, args) ||
            !channel->queueBind("example", "example_queue", "news.music.#"))
            throw std::runtime_error("声明交换机、队列或绑定失败");
        for (int i = 0; i < 10; ++i)
        {
            MQ::BasicProperties properties;
            properties.set_id(MQ::UUIDHelper::uuid());
            properties.set_delivery_mode(MQ::DURABLE);
            properties.set_routing_key("news.music.pop");
            if (!channel->basicPublish("example", &properties, "消息 " + std::to_string(i + 1)))
                throw std::runtime_error("发布失败");
        }
        std::cout << "已发布 10 条消息\n";
    }
    catch (const std::exception &e)
    {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
