#include "../mqclient/mq_connection.hpp"
#include <algorithm>
#include <cstdio>
#include <fstream>
#include <future>
#include <unistd.h>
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
    struct Item { std::string id, body; BasicProperties properties; };
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<Item> items;

    bool attach(const Channel::ptr &ch, const std::string &queue, const std::string &tag,
                const std::shared_ptr<Inbox> &self, bool dead = false)
    {
        auto callback = [self](const std::string &, const BasicProperties *properties, const std::string &body) {
                std::lock_guard<std::mutex> lock(self->mutex);
                self->items.push_back({properties->id(), body, *properties});
                self->changed.notify_all();
            };
        return dead ? ch->consumeDeadLetters(tag, queue, callback)
                    : ch->basicConsume(tag, queue, false, callback);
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
    check(!b->basicAck(first_batch.front().properties), "其他消费者不能错认第一批消息");
    for (size_t i = 0; i < first_batch.size(); ++i)
    {
        const auto expected = "event-" + std::to_string(i);
        check(first_batch[i].id == expected && first_batch[i].body == "body:" + expected, "首批 ID、顺序和消息体");
    }
    check(a->basicAck(first_batch.front().properties), "所属消费者确认");
    check(!a->basicAck(first_batch.front().properties), "重复确认不应当成新确认");

    // 将断开重投验证放在独立队列，不依赖多个活跃消费者的调度先后。
    setup(pub, "retry", DIRECT, "ready", false);
    auto dying = open(first);
    auto before = std::make_shared<Inbox>();
    check(before->attach(dying, "retry", "old", before), "订阅重投队列");
    check(publish(pub, "retry", "ready", "retry-1"), "发布重投消息");
    const auto first_delivery = before->wait(1).front();
    check(first_delivery.id == "retry-1", "收到后未确认");
    first.disconnect();
    check(!dying->basicAck(first_delivery.properties), "断开后调用应返回失败");

    auto successor = open(second);
    auto after = std::make_shared<Inbox>();
    check(after->attach(successor, "retry", "new", after), "重连后订阅");
    check(after->wait(1).front().id == "retry-1", "收回断连消费者的消息");
    check(successor->basicAck(after->wait(1).front().properties), "重投消息能够确认");

    // 取消订阅和断连使用同一条回收路径。
    check(publish(pub, "retry", "ready", "cancel-1"), "发布取消场景消息");
    after->wait(2);
    check(successor->basicCancel(), "取消订阅");
    check(after->attach(successor, "retry", "another", after), "同一信道重新订阅");
    check(after->wait(3).back().id == "cancel-1", "取消后重新投递未确认消息");
    check(successor->basicAck(after->wait(3).back().properties), "取消重投后确认");

    setup(pub, "round_robin", FANOUT, "", false);
    auto rr1 = open(second);
    auto rr2 = open(second);
    auto one = std::make_shared<Inbox>();
    auto two = std::make_shared<Inbox>();
    check(one->attach(rr1, "round_robin", "one", one), "轮询消费者一");
    check(two->attach(rr2, "round_robin", "two", two), "轮询消费者二");
    check(publish(pub, "round_robin", "any", "rr-1"), "广播第一条");
    check(one->wait(1).front().id == "rr-1" && rr1->basicAck(one->wait(1).front().properties), "第一个消费者确认");
    check(publish(pub, "round_robin", "other", "rr-2"), "广播第二条");
    check(two->wait(1).front().id == "rr-2" && rr2->basicAck(two->wait(1).front().properties), "第二个消费者确认");

    setup(pub, "io_failure", DIRECT, "ready", true);
    const auto path = data + "/io_failure.mqd";
    check(std::rename(path.c_str(), (path + ".bak").c_str()) == 0, "准备暂时不可写的消息文件");
    const bool accepted = publish(pub, "io_failure", "ready", "disk-1", true);
    check(std::rename((path + ".bak").c_str(), path.c_str()) == 0, "恢复消息文件");
    check(!accepted, "消息文件不可写时发布失败");
    check(publish(pub, "io_failure", "ready", "disk-1", true), "写失败的 ID 可以重试");
}

ResultCode send(const Channel::ptr &ch, const std::string &name, const std::string &id,
                const std::string &body, DeliveryMode mode = UNDURABLE)
{
    BasicProperties props;
    props.set_id(id);
    props.set_routing_key("rk");
    props.set_delivery_mode(mode);
    return ch->publishStatus(name, &props, body);
}

void limits(int port, const AsyncWorker::ptr &worker)
{
    Connection conn("127.0.0.1", port, worker);
    auto ch = open(conn);
    auto consumer = open(conn);
    google::protobuf::Map<std::string, std::string> args;
    check(ch->declareExchange("limit", DIRECT, false, false, args), "建立限额测试交换机");
    args["max_messages"] = "3";
    args["max_bytes"] = "7";
    args["ack_timeout_ms"] = "350";
    check(ch->declareQueue("limit", false, false, false, args), "建立限额测试队列");
    check(ch->queueBind("limit", "limit", "rk"), "绑定限额测试队列");
    args["ack_timeout_ms"] = "0";
    check(!ch->declareQueue("bad_limit", false, false, false, args), "拒绝非法超时设置");
    check(send(ch, "missing", "x", "x") == RESULT_NOT_FOUND, "交换机不存在");
    check(send(ch, "limit", "too-big", "abcdefgh") == RESULT_QUEUE_FULL, "单条正文超过字节额度");
    check(send(ch, "limit", "A", "abc") == RESULT_OK, "发布 A");
    check(send(ch, "limit", "A", "abc") == RESULT_DUPLICATE_ID, "重复 ID 状态码");
    check(send(ch, "limit", "B", "abc") == RESULT_OK, "发布 B");
    check(send(ch, "limit", "bytes", "ab") == RESULT_QUEUE_FULL, "队列字节额度已满");
    check(send(ch, "limit", "C", "a") == RESULT_OK, "发布 C");
    check(send(ch, "limit", "count", "") == RESULT_QUEUE_FULL, "空正文仍计入条数");

    QueueStats stats;
    check(ch->queueStats("limit", stats) && stats.ready() == 3 && stats.body_bytes() == 7,
          "待投递条数和字节数");
    auto inbox = std::make_shared<Inbox>();
    check(inbox->attach(consumer, "limit", "first", inbox), "订阅限额队列");
    auto first = inbox->wait(3);
    check(ch->queueStats("limit", stats) && stats.unacked() == 3 && stats.body_bytes() == 7,
          "未确认仍占容量");
    check(send(ch, "limit", "blocked", "") == RESULT_QUEUE_FULL, "未确认期间不放行");
    check(consumer->basicAck(first[1].properties), "ACK B 释放容量");
    check(send(ch, "limit", "D", "abc") == RESULT_OK, "确认后可再入队");
    auto next = inbox->wait(5);
    auto again = std::find_if(next.begin() + 3, next.end(), [](const Inbox::Item &item) { return item.id == "A"; });
    check(again != next.end() && again->properties.delivery_tag() != first[0].properties.delivery_tag(),
          "超时后同一 ID 取得新投递编号");
    check(consumer->ackStatus(first[0].id, first[0].properties.delivery_tag()) == RESULT_STALE_ACK,
          "旧 ACK 不能确认新的投递");
    check(consumer->basicAck(again->properties), "新投递可确认");
    check(ch->queueStats("limit", stats) && stats.redeliveries() >= 1 && stats.body_bytes() == 4,
          "重投不重复占用容量");
}

void diskIsolation(int port, const AsyncWorker::ptr &worker, const std::string &data)
{
    Connection conn("127.0.0.1", port, worker);
    auto durable = open(conn);
    auto fast = open(conn);
    setup(durable, "disk", DIRECT, "rk", true);
    setup(fast, "ram", DIRECT, "rk", false);
    const auto gate = data + "/pause-fdatasync";
    const auto entered = gate + ".entered";
    std::ofstream(gate).put('1');
    auto future = std::async(std::launch::async, [&] { return send(durable, "disk", "slow", "abc", DURABLE); });
    bool seen = false;
    for (int n = 0; n < 150; ++n)
    {
        if (::access(entered.c_str(), F_OK) == 0)
        {
            seen = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const auto fast_code = seen ? send(fast, "ram", "fast", "abc") : RESULT_INVALID;
    QueueStats stats;
    const bool reserved = seen && fast->queueStats("disk", stats) &&
        stats.writing() == 1 && stats.ready() == 0 && stats.body_bytes() == 3;
    const bool protected_file = seen && !fast->deleteQueue("disk");
    const bool still_waiting = future.wait_for(std::chrono::milliseconds(0)) == std::future_status::timeout;
    // 不在 gate 保持关闭时抛异常，否则 future 析构将等待磁盘线程。
    std::remove(gate.c_str());
    check(seen, "确认磁盘线程已经进入 fdatasync");
    check(fast_code == RESULT_OK && still_waiting && reserved && protected_file, "磁盘阻塞时内存队列仍能服务，持久化仍未回包");
    check(future.get() == RESULT_OK, "同步完成后才返回持久化发布成功");

    auto inbox = std::make_shared<Inbox>();
    check(inbox->attach(durable, "disk", "disk", inbox), "订阅持久化队列");
    const auto delivery = inbox->wait(1).front().properties;
    const auto file = data + "/disk.mqd";
    check(std::rename(file.c_str(), (file + ".bak").c_str()) == 0, "模拟 ACK 文件写失败");
    const auto code = durable->ackStatus(delivery.id(), delivery.delivery_tag());
    check(std::rename((file + ".bak").c_str(), file.c_str()) == 0, "恢复 ACK 文件");
    check(code == RESULT_STORAGE_ERROR, "确认标记没落盘时不报告 ACK 成功");
    check(fast->queueStats("disk", stats) && stats.unacked() == 1 && stats.body_bytes() == 3,
          "确认失败时保留待确认状态");
    check(durable->basicAck(delivery), "恢复后可重试原确认");
}

void setupDead(const Channel::ptr &ch, const std::string &name, bool durable,
               const char *timeout = "3000")
{
    google::protobuf::Map<std::string, std::string> args;
    check(ch->declareExchange(name, DIRECT, durable, false, args), "声明死信测试交换机");
    args["max_attempts"] = "2";
    args["max_messages"] = "1";
    args["ack_timeout_ms"] = timeout;
    check(ch->declareQueue(name, durable, false, false, args), "创建带重试上限的队列");
    check(ch->queueBind(name, name, "rk"), "绑定死信测试队列");
}

void deadLetter(int port, const AsyncWorker::ptr &worker)
{
    Connection conn("127.0.0.1", port, worker);
    auto admin = open(conn);
    auto source = open(conn);
    auto drain = open(conn);
    setupDead(admin, "poison", false, "500");
    auto live = std::make_shared<Inbox>();
    auto dead = std::make_shared<Inbox>();
    check(live->attach(source, "poison", "source", live), "订阅普通视图");
    check(dead->attach(drain, "poison", "dead", dead, true), "订阅死信视图");
    check(send(admin, "poison", "bad", "original") == RESULT_OK, "发布坏消息");
    const auto first = live->wait(1).front().properties;
    check(source->rejectStatus(first) == RESULT_OK, "第一次拒绝后重试");
    const auto second = live->wait(2).back().properties;
    check(second.delivery_tag() != first.delivery_tag() && second.failed_deliveries() == 1,
          "重投保留 ID 并更新失败次数和投递编号");
    check(source->rejectStatus(first) == RESULT_STALE_ACK, "拒绝过期的投递编号");
    const auto failed = dead->wait(1).front();
    check(failed.id == first.id() && failed.body == "original" &&
          failed.properties.failed_deliveries() == 2 && failed.properties.dead_reason() == DEAD_TIMEOUT,
          "达上限后从死信视图收到同一正文");
    QueueStats stats;
    check(admin->queueStats("poison", stats) && stats.dead_unacked() == 1 &&
          stats.unacked() == 0 && stats.dead_lettered() == 1 && stats.max_attempts() == 2,
          "死信状态可查看");
    check(send(admin, "poison", "blocked", "x") == RESULT_QUEUE_FULL,
          "死信未处理仍计入限额");
    check(drain->rejectStatus(failed.properties) == RESULT_INVALID, "不能把死信重新拒绝回普通队列");
    check(drain->basicAck(failed.properties), "确认死信释放额度");
    check(live->remainsAt(2), "达到上限后不在普通视图再次收到");

    check(send(admin, "poison", "direct", "bad") == RESULT_OK, "发布直接拒绝消息");
    const auto direct = live->wait(3).back().properties;
    check(source->rejectStatus(direct, false) == RESULT_OK, "无需重试时直接死信");
    const auto letter = dead->wait(2).back().properties;
    check(letter.id() == "direct" && letter.dead_reason() == DEAD_REJECTED &&
          letter.failed_deliveries() == 1, "直接死信包含失败原因和次数");
    check(drain->basicAck(letter), "确认直接死信");
    check(admin->queueStats("poison", stats) && stats.body_bytes() == 0 && stats.dead_unacked() == 0,
          "所有消息完成后额度归零");
}

void deadRestart(int port, const AsyncWorker::ptr &worker, const std::string &phase, const std::string &dir)
{
    Connection admin_conn("127.0.0.1", port, worker);
    auto admin = open(admin_conn);
    if (phase == "dead_write")
    {
        setupDead(admin, "durable_dead", true);
        setupDead(admin, "durable_retry", true);
        check(send(admin, "durable_dead", "must_survive", "disk-body", DURABLE) == RESULT_OK, "发布持久化死信样本");
        auto normal = open(admin_conn);
        auto live = std::make_shared<Inbox>();
        check(live->attach(normal, "durable_dead", "writer", live), "订阅持久化普通视图");
        auto delivery = live->wait(1).front().properties;
        const auto file = dir + "/durable_dead.mqd";
        const auto before = std::ifstream(file, std::ios::binary | std::ios::ate).tellg();
        std::ofstream(dir + "/fail-fdatasync").put('1');
        const auto failed = normal->rejectStatus(delivery, false);
        const auto after = std::ifstream(file, std::ios::binary | std::ios::ate).tellg();
        check(before > 0 && before == after, "同步失败时回滚追加记录");
        QueueStats stats;
        check(failed == RESULT_STORAGE_ERROR && admin->queueStats("durable_dead", stats) &&
              stats.unacked() == 1 && stats.dead_ready() == 0 && stats.body_bytes() == 9,
              "死信写入失败不丢弃原消息或释放容量");
        check(normal->rejectStatus(delivery, false) == RESULT_OK, "恢复后可用原编号重试");

        Connection dropping("127.0.0.1", port, worker);
        auto consumer = open(dropping);
        auto inbox = std::make_shared<Inbox>();
        check(inbox->attach(consumer, "durable_retry", "drop", inbox), "订阅重试样本");
        check(send(admin, "durable_retry", "retry_count", "again", DURABLE) == RESULT_OK, "发布重试样本");
        inbox->wait(1);
        dropping.disconnect();
        for (int i = 0; i < 150; ++i)
        {
            if (admin->queueStats("durable_retry", stats) && stats.ready() == 1)
                return;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        throw std::runtime_error("等待持久化重试落盘");
    }

    auto dl = open(admin_conn);
    auto dead = std::make_shared<Inbox>();
    check(dead->attach(dl, "durable_dead", "reader", dead, true), "重启后可订阅原死信视图");
    if (phase == "dead_read")
    {
        auto saved = dead->wait(1).front();
        check(saved.id == "must_survive" && saved.body == "disk-body" &&
              saved.properties.dead_reason() == DEAD_REJECTED, "死信状态和正文重启后恢复");
        check(dl->basicAck(saved.properties), "确认恢复的死信");

        auto live = std::make_shared<Inbox>();
        auto consumer = open(admin_conn);
        auto retry_dead = std::make_shared<Inbox>();
        auto dl_retry = open(admin_conn);
        check(live->attach(consumer, "durable_retry", "resume", live), "恢复已重试的消息");
        check(retry_dead->attach(dl_retry, "durable_retry", "terminal", retry_dead, true), "订阅重试队列死信");
        const auto item = live->wait(1).front().properties;
        check(item.failed_deliveries() == 1, "失败次数跨进程重启保留");
        check(consumer->rejectStatus(item) == RESULT_OK, "达到上限转死信");
        const auto terminal = retry_dead->wait(1).front().properties;
        check(terminal.failed_deliveries() == 2 && terminal.id() == item.id() &&
              terminal.dead_reason() == DEAD_REJECTED, "达到上限后的持久化死信");
        check(dl_retry->basicAck(terminal), "确认第二条持久化死信");
    }
    else
    {
        QueueStats stats;
        check(dead->remainsAt(0), "再次重启不恢复已确认的死信");
        check(admin->queueStats("durable_retry", stats) && stats.dead_ready() == 0 &&
              stats.ready() == 0 && stats.body_bytes() == 0, "重试队列也不恢复已确认死信");
    }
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
        const auto delivered = inbox->wait(3);
        check(ch->basicAck(delivered.back().properties), "写入持久化确认");
        return;
    }

    auto inbox = std::make_shared<Inbox>();
    check(inbox->attach(ch, "durable", "reader", inbox), "重启后订阅原队列");
    if (phase == "read")
    {
        auto items = inbox->wait(1);
        check(items.front().id == "recovered" && items.front().body == "body:recovered", "恢复未确认的持久化消息");
        check(inbox->remainsAt(1), "不恢复已确认或非持久化消息");
        check(ch->basicAck(items.front().properties), "确认恢复消息");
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
        else if (phase == "limits")
            limits(port, worker);
        else if (phase == "disk")
            diskIsolation(port, worker, argv[3]);
        else if (phase == "dead")
            deadLetter(port, worker);
        else if (phase.find("dead_") == 0)
            deadRestart(port, worker, phase, argv[3]);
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
