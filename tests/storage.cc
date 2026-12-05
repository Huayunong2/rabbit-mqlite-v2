#include "../mqserver/mq_message.hpp"
#include <cstdlib>
#include <stdexcept>

namespace
{
void check(bool ok, const char *what)
{
    if (!ok)
        throw std::runtime_error(what);
}

MQ::MessagePtr entry(const char *flag, uint32_t failures = 0,
                     MQ::DeadReason reason = MQ::DEAD_NONE)
{
    auto msg = std::make_shared<MQ::Message>();
    auto payload = msg->mutable_payload();
    payload->set_valid(flag);
    auto props = payload->mutable_properties();
    props->set_id("record");
    props->set_delivery_mode(MQ::DURABLE);
    props->set_failed_deliveries(failures);
    props->set_dead_reason(reason);
    if (std::string(flag) == "1")
        payload->set_body("original");
    return msg;
}
}

int main()
{
    char path[] = "/tmp/mq-storage-XXXXXX";
    if (!::mkdtemp(path))
        return 1;
    int status = 0;
    MQ::MessageMapper file(path, "queue");
    try
    {
        check(file.insert({entry("1"), entry("r", 1), entry("r", 2, MQ::DEAD_TIMEOUT)}),
              "写正文和失败记录");
        std::list<MQ::MessagePtr> compacted;
        check(file.compact(compacted) && compacted.size() == 1, "压缩时保留一条有效消息");
        const auto &record = compacted.front()->payload();
        check(record.valid() == "2" && record.body() == "original" &&
              record.properties().failed_deliveries() == 2 &&
              record.properties().dead_reason() == MQ::DEAD_TIMEOUT,
              "压缩后仍保留死信信息");
        check(file.remove(compacted.front()), "用新偏移确认压缩后的死信");
        std::list<MQ::MessageMapper::Record> live;
        size_t total = 0;
        check(file.load(live, total) && live.empty(), "已确认死信不恢复");
        check(file.insert({entry("1")}) && file.load(live, total) && live.size() == 1 &&
              live.front().failures == 0 && live.front().reason == MQ::DEAD_NONE,
              "确认后可复用 ID，不继承旧失败记录");
        std::cout << "PASS storage_compaction\n";
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        status = 1;
    }
    file.removeMsgFile();
    ::rmdir(path);
    return status;
}
