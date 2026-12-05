#include "../mqclient/mq_connection.hpp"
#include <algorithm>
#include <cstdio>
#include <stdexcept>

namespace
{
using namespace MQ;

void check(bool ok, const char *what)
{
    if (!ok)
        throw std::runtime_error(what);
}

struct Inbox
{
    struct Item { std::string id, body; };
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<Item> items;

    bool attach(const Channel::ptr &ch, const std::string &queue, const std::string &tag,
                const std::shared_ptr<Inbox> &self)
    {
        return ch->basicConsume(tag, queue, false,
            [self](const std::string &, const BasicProperties *properties, const std::string &body) {
                std::lock_guard<std::mutex> lock(self->mutex);
                self->items.push_back({properties->id(), body});
                self->changed.notify_all();
            });
    }

    std::vector<Item> wait(size_t count)
    {
        std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock, std::chrono::seconds(4), [&] { return items.size() >= count; }),
              "等待消息超时");
        return items;
    }

    bool remainsAt(size_t count)
    {
        std::unique_lock<std::mutex> lock(mutex);
        if (items.size() != count)
            return false;
        return !changed.wait_for(lock, std::chrono::milliseconds(200), [&] { return items.size() != count; });
    }
};

Channel::ptr open(Connection &conn)
{
    auto ch = conn.openChannel();
    check(static_cast<bool>(ch), "打开信道");
    return ch;
}

void setup(const Channel::ptr &ch, const std::string &name, ExchangeType type,
           const std::string &binding, bool durable)
{
    google::protobuf::Map<std::string, std::string> args;
    check(ch->declareExchange(name, type, durable, false, args), "声明交换机");
    check(ch->declareQueue(name, durable, false, false, args), "声明队列");
    check(ch->queueBind(name, name, binding), "绑定队列");
}

bool publish(const Channel::ptr &ch, const std::string &exchange,
             const std::string &key, const std::string &id, bool durable = false)
{
    BasicProperties properties;
    properties.set_id(id);
    properties.set_routing_key(key);
    properties.set_delivery_mode(durable ? DURABLE : UNDURABLE);
    return ch->basicPublish(exchange, &properties, "body:" + id);
}

void live(int port, const AsyncWorker::ptr &worker, const std::string &data)
{
    Connection publisher("127.0.0.1", port, worker);
    auto pub = open(publisher);
    setup(pub, "events", TOPIC, "news.#", false);
    check(!publish(pub, "events", "sports", "unrouted"), "无路由不应报告成功");
    for (int i = 0; i < 130; ++i)
        check(publish(pub, "events", "news", "event-" + std::to_string(i)), "无消费者时发布入队");
    check(!publish(pub, "events", "news", "event-0"), "拒绝仍在队列里的重复 ID");

    Connection first("127.0.0.1", port, worker);
    auto a = open(first);
    auto inbox = std::make_shared<Inbox>();
    check(inbox->attach(a, "events", "first", inbox), "订阅后应开始投递积压消息");
    auto first_batch = inbox->wait(64);
    check(inbox->remainsAt(64), "未确认消息不得超过 64 条");

    Connection second("127.0.0.1", port, worker);
    auto b = open(second);
    auto second_inbox = std::make_shared<Inbox>();
    check(!second_inbox->attach(b, "events", "first", second_inbox), "拒绝重复消费者标签");
    check(second_inbox->attach(b, "events", "second", second_inbox), "第二个消费者订阅");
    check(!b->basicAck(first_batch.front().id), "其他消费者不能错认第一批消息");
    for (size_t i = 0; i < first_batch.size(); ++i)
    {
        const auto expected = "event-" + std::to_string(i);
        check(first_batch[i].id == expected && first_batch[i].body == "body:" + expected, "首批 ID、顺序和消息体");
    }
    check(a->basicAck("event-0"), "所属消费者确认");
    check(!a->basicAck("event-0"), "重复确认不应当成新确认");

    // 将断开重投验证放在独立队列，不依赖多个活跃消费者的调度先后。
    setup(pub, "retry", DIRECT, "ready", false);
    auto dying = open(first);
    auto before = std::make_shared<Inbox>();
    check(before->attach(dying, "retry", "old", before), "订阅重投队列");
    check(publish(pub, "retry", "ready", "retry-1"), "发布重投消息");
    check(before->wait(1).front().id == "retry-1", "收到后未确认");
    first.disconnect();
    check(!dying->basicAck("retry-1"), "断开后调用应返回失败");

    auto successor = open(second);
    auto after = std::make_shared<Inbox>();
    check(after->attach(successor, "retry", "new", after), "重连后订阅");
    check(after->wait(1).front().id == "retry-1", "收回断连消费者的消息");
    check(successor->basicAck("retry-1"), "重投消息能够确认");

    // 取消订阅和断连使用同一条回收路径。
    check(publish(pub, "retry", "ready", "cancel-1"), "发布取消场景消息");
    after->wait(2);
    check(successor->basicCancel(), "取消订阅");
    check(after->attach(successor, "retry", "another", after), "同一信道重新订阅");
    check(after->wait(3).back().id == "cancel-1", "取消后重新投递未确认消息");
    check(successor->basicAck("cancel-1"), "取消重投后确认");

    setup(pub, "round_robin", FANOUT, "", false);
    auto rr1 = open(second);
    auto rr2 = open(second);
    auto one = std::make_shared<Inbox>();
    auto two = std::make_shared<Inbox>();
    check(one->attach(rr1, "round_robin", "one", one), "轮询消费者一");
    check(two->attach(rr2, "round_robin", "two", two), "轮询消费者二");
    check(publish(pub, "round_robin", "any", "rr-1"), "广播第一条");
    check(one->wait(1).front().id == "rr-1" && rr1->basicAck("rr-1"), "第一个消费者确认");
    check(publish(pub, "round_robin", "other", "rr-2"), "广播第二条");
    check(two->wait(1).front().id == "rr-2" && rr2->basicAck("rr-2"), "第二个消费者确认");

    setup(pub, "io_failure", DIRECT, "ready", true);
    const auto path = data + "/io_failure.mqd";
    check(std::rename(path.c_str(), (path + ".bak").c_str()) == 0, "准备暂时不可写的消息文件");
    const bool accepted = publish(pub, "io_failure", "ready", "disk-1", true);
    check(std::rename((path + ".bak").c_str(), path.c_str()) == 0, "恢复消息文件");
    check(!accepted, "消息文件不可写时发布失败");
    check(publish(pub, "io_failure", "ready", "disk-1", true), "写失败的 ID 可以重试");
}

void restart(int port, const AsyncWorker::ptr &worker, const std::string &phase)
{
    Connection conn("127.0.0.1", port, worker);
    auto ch = open(conn);
    if (phase == "write")
    {
        setup(ch, "durable", DIRECT, "rk", true);
        check(publish(ch, "durable", "rk", "recovered", true), "持久化发布");
        check(publish(ch, "durable", "rk", "ephemeral"), "非持久化发布");
        check(publish(ch, "durable", "rk", "already-acked", true), "发布待确认的持久化消息");
        auto inbox = std::make_shared<Inbox>();
        check(inbox->attach(ch, "durable", "writer", inbox), "订阅并确认其中一条");
        inbox->wait(3);
        check(ch->basicAck("already-acked"), "写入持久化确认");
        return;
    }

    auto inbox = std::make_shared<Inbox>();
    check(inbox->attach(ch, "durable", "reader", inbox), "重启后订阅原队列");
    if (phase == "read")
    {
        auto items = inbox->wait(1);
        check(items.front().id == "recovered" && items.front().body == "body:recovered", "恢复未确认的持久化消息");
        check(inbox->remainsAt(1), "不恢复已确认或非持久化消息");
        check(ch->basicAck("recovered"), "确认恢复消息");
    }
    else
        check(inbox->remainsAt(0), "第二次重启不重复投递已确认消息");
}
}

int main(int argc, char **argv)
{
    if (argc != 4)
        return 2;
    try
    {
        auto worker = std::make_shared<MQ::AsyncWorker>();
        const int port = std::stoi(argv[1]);
        const std::string phase = argv[2];
        if (phase == "live")
            live(port, worker, argv[3]);
        else
            restart(port, worker, phase);
        std::cout << "PASS " << phase << '\n';
    }
    catch (const std::exception &e)
    {
        std::cerr << "FAIL: " << e.what() << '\n';
        return 1;
    }
}
