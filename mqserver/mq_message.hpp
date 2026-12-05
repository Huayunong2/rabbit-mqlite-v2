#ifndef __M_MSG_H__
#define __M_MSG_H__
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include "../mqcommon/mq_proto.pb.h"
#include "mq_consumer.hpp"
#include "mq_disk.hpp"
#include <muduo/net/EventLoop.h>
#include <chrono>
#include <atomic>
#include <map>
#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <unordered_set>
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <list>

namespace MQ
{
#define DATAFILE_SUBFIX ".mqd"
#define TMPFILE_SUBFIX ".mqd.tmp"
    using MessagePtr = std::shared_ptr<MQ::Message>;
    class MessageMapper
    {
        struct File
        {
            explicit File(int value) : fd(value) {}
            ~File() { if (fd >= 0) ::close(fd); }
            File(const File &) = delete;
            File &operator=(const File &) = delete;
            int fd;
        };

    public:
        MessageMapper(const std::string &basedir, const std::string &qname)
        {
            const auto dir = basedir.empty() || basedir.back() != '/' ? basedir + "/" : basedir;
            _datafile = dir + qname + DATAFILE_SUBFIX;
            _tmpfile = dir + qname + TMPFILE_SUBFIX;
            FileHelper::createDirectory(dir);
            File file(::open(_datafile.c_str(), O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0640));
            if (file.fd < 0)
                ELOG("无法打开队列文件 %s", _datafile.c_str());
        }

        void removeMsgFile()
        {
            ::unlink(_datafile.c_str());
            ::unlink(_tmpfile.c_str());
        }

        bool insert(const std::vector<MessagePtr> &messages)
        {
            File file(::open(_datafile.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW));
            if (file.fd < 0)
                return false;
            const auto end = ::lseek(file.fd, 0, SEEK_END);
            if (end < 0)
                return false;
            auto offset = static_cast<std::uint64_t>(end);
            bool ok = true;
            for (const auto &msg : messages)
            {
                if (!append(file.fd, offset, msg))
                {
                    ok = false;
                    break;
                }
            }
            if (!ok || !sync(file.fd))
            {
                // 保留之前已成功写入的记录，不让半条记录挡住后续恢复。
                if (::ftruncate(file.fd, end) != 0 || !sync(file.fd))
                    ELOG("回滚队列文件失败: %s", _datafile.c_str());
                return false;
            }
            return true;
        }

        bool remove(const MessagePtr &msg)
        {
            auto payload = msg->payload();
            payload.set_valid("0");
            const auto body = payload.SerializeAsString();
            if (body.size() != msg->length())
                return false;
            File file(::open(_datafile.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW));
            return file.fd >= 0 && write(file.fd, body.data(), body.size(), msg->offset()) && sync(file.fd);
        }

        bool load(std::list<MessagePtr> &result, size_t &total) const
        {
            File file(::open(_datafile.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
            struct stat info {};
            if (file.fd < 0 || ::fstat(file.fd, &info) != 0 || !S_ISREG(info.st_mode))
                return false;
            const auto size = static_cast<std::uint64_t>(info.st_size);
            std::uint64_t offset = 0;
            // 保留原有格式：本机 size_t 长度 + Protobuf 消息体。
            while (offset < size)
            {
                size_t length = 0;
                if (size - offset < sizeof(length) ||
                    !read(file.fd, reinterpret_cast<char *>(&length), sizeof(length), offset))
                    return false;
                offset += sizeof(length);
                if (length == 0 || length > kMaxRecord || length > size - offset ||
                    offset + length > UINT32_MAX)
                    return false;
                std::string body(length, '\0');
                if (!read(file.fd, &body[0], length, offset))
                    return false;
                auto msg = std::make_shared<Message>();
                if (!msg->mutable_payload()->ParseFromString(body) ||
                    (msg->payload().valid() != "0" && msg->payload().valid() != "1"))
                    return false;
                msg->set_offset(offset);
                msg->set_length(length);
                offset += length;
                ++total;
                if (msg->payload().valid() == "1")
                    result.push_back(std::move(msg));
            }
            return true;
        }

        bool compact(std::list<MessagePtr> &result)
        {
            size_t total = 0;
            if (!load(result, total))
                return false;
            File file(::open(_tmpfile.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0640));
            if (file.fd < 0)
                return false;
            std::uint64_t offset = 0;
            for (const auto &msg : result)
            {
                if (!append(file.fd, offset, msg))
                    return false;
            }
            // 直接替换，不先删除原文件；整理失败时沿用原偏移。
            return sync(file.fd) && ::rename(_tmpfile.c_str(), _datafile.c_str()) == 0;
        }

    private:
        static constexpr size_t kMaxRecord = 64 * 1024 * 1024;

        static bool sync(int fd)
        {
            int ret;
            do { ret = ::fdatasync(fd); } while (ret < 0 && errno == EINTR);
            return ret == 0;
        }

        static bool read(int fd, char *data, size_t length, std::uint64_t offset)
        {
            while (length > 0)
            {
                auto n = ::pread(fd, data, length, offset);
                if (n < 0 && errno == EINTR)
                    continue;
                if (n <= 0)
                    return false;
                data += n;
                offset += n;
                length -= n;
            }
            return true;
        }

        static bool write(int fd, const char *data, size_t length, std::uint64_t offset)
        {
            while (length > 0)
            {
                auto n = ::pwrite(fd, data, length, offset);
                if (n < 0 && errno == EINTR)
                    continue;
                if (n <= 0)
                    return false;
                data += n;
                offset += n;
                length -= n;
            }
            return true;
        }

        static bool append(int fd, std::uint64_t &offset, const MessagePtr &msg)
        {
            const auto body = msg->payload().SerializeAsString();
            const auto length = body.size();
            if (length > kMaxRecord || offset + sizeof(length) + length > UINT32_MAX ||
                !write(fd, reinterpret_cast<const char *>(&length), sizeof(length), offset) ||
                !write(fd, body.data(), length, offset + sizeof(length)))
                return false;
            msg->set_offset(offset + sizeof(length));
            msg->set_length(length);
            offset += sizeof(length) + length;
            return true;
        }

        std::string _datafile;
        std::string _tmpfile;
    };

    struct QueueLimits
    {
        size_t messages = 16384;
        size_t bytes = 64 * 1024 * 1024;
        unsigned ack_timeout_ms = 30000;

        static bool parse(const google::protobuf::Map<std::string, std::string> &args, QueueLimits &out)
        {
            auto number = [&](const char *key, size_t min, size_t max, size_t &value) {
                const auto it = args.find(key);
                if (it == args.end())
                    return true;
                size_t n = 0;
                if (it->second.empty() || it->second.size() > 10)
                    return false;
                for (char c : it->second)
                {
                    if (c < '0' || c > '9' || n > max / 10)
                        return false;
                    n = n * 10 + static_cast<unsigned>(c - '0');
                }
                if (n < min || n > max)
                    return false;
                value = n;
                return true;
            };
            size_t timeout = out.ack_timeout_ms;
            if (!number("max_messages", 1, 1000000, out.messages) ||
                !number("max_bytes", 1, 1024 * 1024 * 1024, out.bytes) ||
                !number("ack_timeout_ms", 50, 3600000, timeout))
                return false;
            out.ack_timeout_ms = static_cast<unsigned>(timeout);
            return true;
        }
    };

    using ResultCallback = std::function<void(ResultCode)>;
    using QueueClock = std::chrono::steady_clock;

    class QueueMessage : public std::enable_shared_from_this<QueueMessage>
    {
        struct DiskState
        {
            explicit DiskState(const std::string &dir, const std::string &name) : file(dir, name) {}
            MessageMapper file;
            std::unordered_map<std::string, MessagePtr> records;
            size_t total = 0;
            bool healthy = true;

            bool insert(const std::vector<MessagePtr> &messages)
            {
                if (!healthy)
                    return false;
                std::vector<MessagePtr> batch;
                batch.reserve(messages.size());
                for (const auto &wire : messages)
                {
                    auto record = std::make_shared<Message>(*wire);
                    record->mutable_payload()->set_valid("1");
                    batch.push_back(std::move(record));
                }
                if (!file.insert(batch))
                    return false;
                for (auto &record : batch)
                    records.emplace(record->payload().properties().id(), record);
                total += batch.size();
                return true;
            }

            bool ack(const std::string &id)
            {
                auto it = records.find(id);
                if (!healthy || it == records.end() || !file.remove(it->second))
                    return false;
                records.erase(it);
                if (total > 2000 && records.size() < total / 2)
                {
                    std::list<MessagePtr> current;
                    if (file.compact(current))
                    {
                        records.clear();
                        for (auto &record : current)
                            records.emplace(record->payload().properties().id(), record);
                        total = current.size();
                    }
                }
                return true;
            }
        };

        struct Pending
        {
            MessagePtr message;
            Consumer::ptr consumer;
            uint64_t tag;
            QueueClock::time_point deadline;
            bool acking = false;
            bool cancelled = false;
        };

    public:
        using ptr = std::shared_ptr<QueueMessage>;
        struct Delivery { MessagePtr message; uint64_t tag = 0; };

        QueueMessage(const std::string &dir, const std::string &name,
                     QueueLimits limits, DiskExecutor &disk)
            : _limits(limits), _disk_executor(disk), _disk(dir, name)
        {
            // 恢复发生在接入请求之前。磁盘线程接管后，文件偏移不再跨线程共享。
            std::list<MessagePtr> recovered;
            _disk.healthy = _disk.file.load(recovered, _disk.total);
            if (!_disk.healthy)
            {
                ELOG("队列 %s 的消息文件读取失败", name.c_str());
                return;
            }
            for (auto &record : recovered)
            {
                const auto &id = record->payload().properties().id();
                if (_active.insert(id).second)
                {
                    _disk.records.emplace(id, record);
                    auto message = std::make_shared<Message>();
                    *message->mutable_payload() = record->payload();
                    _bytes += message->payload().body().size();
                    _ready.push_back(std::move(message));
                }
            }
        }

        // 下面的队列状态只由服务端 EventLoop 读写。
        void publish(muduo::net::EventLoop *loop, const BasicProperties *properties,
                     const std::string &body, bool durable_queue, ResultCallback done)
        {
            const auto id = properties && !properties->id().empty() ? properties->id() : UUIDHelper::uuid();
            if (_active.count(id))
                return done(RESULT_DUPLICATE_ID);
            if (_active.size() >= _limits.messages || body.size() > _limits.bytes ||
                _bytes > _limits.bytes - body.size())
                return done(RESULT_QUEUE_FULL);

            auto msg = std::make_shared<Message>();
            auto payload = msg->mutable_payload();
            payload->set_body(body);
            auto bp = payload->mutable_properties();
            bp->set_id(id);
            if (properties)
                bp->set_routing_key(properties->routing_key());
            const bool durable = durable_queue && (!properties || properties->delivery_mode() == DURABLE);
            bp->set_delivery_mode(durable ? DURABLE : UNDURABLE);
            _active.insert(id);
            _bytes += body.size();
            if (!durable)
            {
                _ready.push_back(std::move(msg));
                return done(RESULT_OK);
            }

            _staged.push_back({std::move(msg), std::move(done)});
            ++_writing;
            ++_disk_jobs;
            if (_staged.size() == 1)
            {
                auto self = shared_from_this();
                loop->queueInLoop([self, loop] { self->flush(loop); });
            }
        }

        Delivery take(const Consumer::ptr &consumer)
        {
            if (_ready.empty())
                return {};
            auto msg = _ready.front();
            // 进程内不重复，删队列重建也不能让旧 ACK 撞上新投递。
            static std::atomic<uint64_t> next_tag{1};
            const uint64_t tag = next_tag.fetch_add(1, std::memory_order_relaxed);
            const auto &id = msg->payload().properties().id();
            _pending.emplace(id, Pending{msg, consumer, tag,
                QueueClock::now() + std::chrono::milliseconds(_limits.ack_timeout_ms)});
            _leases.emplace(tag, id);
            ++consumer->pending;
            _ready.pop_front();
            return {msg, tag};
        }

        void ack(muduo::net::EventLoop *loop, const std::string &id,
                 const Consumer::ptr &consumer, uint64_t tag, ResultCallback done)
        {
            auto it = _pending.find(id);
            if (it == _pending.end() || it->second.consumer != consumer || !tag ||
                it->second.tag != tag || it->second.acking || it->second.deadline <= QueueClock::now())
                return done(RESULT_STALE_ACK);

            if (it->second.message->payload().properties().delivery_mode() != DURABLE)
            {
                finishAck(it);
                return done(RESULT_OK);
            }
            auto self = shared_from_this();
            if (!_disk_executor.post([self, loop, id, done] {
                const bool ok = self->_disk.ack(id);
                loop->queueInLoop([self, id, ok, done] {
                    --self->_disk_jobs;
                    auto entry = self->_pending.find(id);
                    if (ok)
                        self->finishAck(entry);
                    else if (entry->second.cancelled || entry->second.consumer->auto_ack)
                        self->retry(entry);
                    else
                    {
                        entry->second.acking = false;
                        self->_leases.emplace(entry->second.tag, id);
                    }
                    done(ok ? RESULT_OK : RESULT_STORAGE_ERROR);
                });
            }))
                return done(RESULT_STORAGE_BUSY);
            it->second.acking = true;
            _leases.erase(tag);
            ++_disk_jobs;
        }

        bool expire(QueueClock::time_point now)
        {
            std::vector<Pending> expired;
            while (!_leases.empty())
            {
                auto it = _pending.find(_leases.begin()->second);
                if (it->second.deadline > now)
                    break;
                expired.push_back(extract(it));
            }
            reinsert(expired);
            return !expired.empty();
        }

        void requeue(const Consumer::ptr &consumer)
        {
            std::vector<Pending> released;
            for (auto it = _pending.begin(); it != _pending.end();)
            {
                auto current = it++;
                if (current->second.consumer != consumer)
                    continue;
                if (current->second.acking)
                    current->second.cancelled = true;
                else
                    released.push_back(extract(current));
            }
            reinsert(released);
        }

        size_t ready() const { return _ready.size(); }
        bool busy() const { return _disk_jobs != 0; }
        void removeFile() { _disk.file.removeMsgFile(); } // 调用前已检查没有磁盘任务。

        QueueStats stats() const
        {
            QueueStats out;
            out.set_ready(_ready.size());
            out.set_unacked(_pending.size());
            out.set_writing(_writing);
            out.set_body_bytes(_bytes);
            out.set_redeliveries(_redeliveries);
            out.set_max_messages(_limits.messages);
            out.set_max_body_bytes(_limits.bytes);
            return out;
        }

    private:
        using PendingMap = std::unordered_map<std::string, Pending>;

        struct Write
        {
            MessagePtr message;
            ResultCallback done;
        };

        void flush(muduo::net::EventLoop *loop)
        {
            // 同一轮内同一个文件最多合 64 条 / 4 MiB，同步完成后才回包。
            auto batch = std::make_shared<std::vector<Write>>();
            size_t bytes = 0;
            while (!_staged.empty() && batch->size() < 64)
            {
                const auto size = _staged.front().message->payload().body().size();
                if (!batch->empty() && bytes + size > 4 * 1024 * 1024)
                    break;
                bytes += size;
                batch->push_back(std::move(_staged.front()));
                _staged.pop_front();
            }
            auto self = shared_from_this();
            if (!_disk_executor.post([self, loop, batch] {
                std::vector<MessagePtr> messages;
                messages.reserve(batch->size());
                for (const auto &entry : *batch)
                    messages.push_back(entry.message);
                const auto code = self->_disk.insert(messages) ? RESULT_OK : RESULT_STORAGE_ERROR;
                loop->queueInLoop([self, batch, code] { self->finishWrites(*batch, code); });
            }))
                finishWrites(*batch, RESULT_STORAGE_BUSY);
            if (!_staged.empty())
                loop->queueInLoop([self, loop] { self->flush(loop); });
        }

        void finishWrites(const std::vector<Write> &batch, ResultCode code)
        {
            _writing -= batch.size();
            _disk_jobs -= batch.size();
            for (const auto &entry : batch)
            {
                if (code == RESULT_OK)
                    _ready.push_back(entry.message);
                else
                    release(entry.message);
                entry.done(code);
            }
        }

        void release(const MessagePtr &msg)
        {
            _bytes -= msg->payload().body().size();
            _active.erase(msg->payload().properties().id());
        }

        Pending extract(PendingMap::iterator it)
        {
            auto item = std::move(it->second);
            _leases.erase(item.tag);
            --item.consumer->pending;
            _pending.erase(it);
            return item;
        }

        void finishAck(PendingMap::iterator it)
        {
            auto item = extract(it);
            release(item.message);
        }

        void retry(PendingMap::iterator it)
        {
            auto item = extract(it);
            _ready.push_front(std::move(item.message));
            ++_redeliveries;
        }

        void reinsert(std::vector<Pending> &items)
        {
            std::sort(items.begin(), items.end(), [](const Pending &a, const Pending &b) {
                return a.tag > b.tag;
            });
            for (auto &item : items)
                _ready.push_front(std::move(item.message));
            _redeliveries += items.size();
        }

        QueueLimits _limits;
        DiskExecutor &_disk_executor;
        DiskState _disk;
        std::list<MessagePtr> _ready;
        std::deque<Write> _staged;
        PendingMap _pending;
        std::map<uint64_t, std::string> _leases; // 固定超时，按投递序号找到最早到期项。
        std::unordered_set<std::string> _active;
        size_t _bytes = 0, _writing = 0, _disk_jobs = 0, _redeliveries = 0;
    };

    class MessageManager
    {
    public:
        using ptr = std::shared_ptr<MessageManager>;
        explicit MessageManager(std::string directory) : _directory(std::move(directory)) {}

        void initQueueMessage(const std::string &name, const QueueLimits &limits)
        {
            if (!_queues.count(name))
                _queues.emplace(name, std::make_shared<QueueMessage>(_directory, name, limits, _disk));
        }

        QueueMessage::ptr find(const std::string &name) const
        {
            const auto it = _queues.find(name);
            return it == _queues.end() ? nullptr : it->second;
        }

        bool destroyQueueMessage(const std::string &name)
        {
            const auto it = _queues.find(name);
            if (it == _queues.end())
                return true;
            if (it->second->busy())
                return false;
            it->second->removeFile();
            _queues.erase(it);
            return true;
        }

        void clear()
        {
            for (auto it = _queues.begin(); it != _queues.end();)
            {
                const auto name = (it++)->first;
                destroyQueueMessage(name);
            }
        }

        void stopDisk() { _disk.stop(); }

        template <class Callback>
        void tick(Callback callback)
        {
            const auto now = QueueClock::now();
            for (const auto &entry : _queues)
            {
                entry.second->expire(now);
                if (entry.second->ready())
                    callback(entry.first);
            }
        }

    private:
        std::string _directory;
        DiskExecutor _disk;
        std::unordered_map<std::string, QueueMessage::ptr> _queues;
    };
}
#endif
