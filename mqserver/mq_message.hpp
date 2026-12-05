#ifndef __M_MSG_H__
#define __M_MSG_H__
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"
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

        bool insert(const MessagePtr &msg)
        {
            File file(::open(_datafile.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW));
            if (file.fd < 0)
                return false;
            const auto end = ::lseek(file.fd, 0, SEEK_END);
            if (end < 0)
                return false;
            auto offset = static_cast<std::uint64_t>(end);
            if (!append(file.fd, offset, msg) || !sync(file.fd))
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

    class QueueMessage
    {
    public:
        using ptr = std::shared_ptr<QueueMessage>;
        QueueMessage(std::string &basedir, const std::string &qname)
            : _qname(qname),
              _valid_count(0),
              _total_count(0),
              _mapper(basedir, qname)
        {
        }

        // 单独列出一个函数而不是放在构造函数中，保证不会发生锁冲突
        bool recovery()
        {
            // 恢复历史消息
            std::unique_lock<std::mutex> lock(_mutex);
            std::list<MessagePtr> messages;
            _storage_ok = _mapper.load(messages, _total_count);
            if (!_storage_ok)
            {
                ELOG("队列 %s 的消息文件读取失败，停止写入该文件", _qname.c_str());
                return false;
            }
            for (auto &msg : messages)
            {
                const auto &id = msg->payload().properties().id();
                if (_active_ids.insert(id).second)
                {
                    _msgs.push_back(msg);
                    _durable_msgs.emplace(id, msg);
                }
            }
            _valid_count = _msgs.size();
            return true;
        }

        bool insert(const BasicProperties *bp, const std::string &body, bool queue_is_durable)
        {
            // 1.构造消息对象
            MessagePtr msg = std::make_shared<Message>();
            msg->mutable_payload()->set_body(body);
            if (bp != nullptr)
            {
                DeliveryMode mode = queue_is_durable ? bp->delivery_mode() : DeliveryMode::UNDURABLE;
                msg->mutable_payload()->mutable_properties()->set_id(bp->id().empty() ? UUIDHelper::uuid() : bp->id());
                msg->mutable_payload()->mutable_properties()->set_delivery_mode(mode);
                msg->mutable_payload()->mutable_properties()->set_routing_key(bp->routing_key());
            }
            else
            {
                DeliveryMode mode = queue_is_durable ? DeliveryMode::DURABLE : DeliveryMode::UNDURABLE;
                msg->mutable_payload()->mutable_properties()->set_id(UUIDHelper::uuid());
                msg->mutable_payload()->mutable_properties()->set_delivery_mode(mode);
                msg->mutable_payload()->mutable_properties()->set_routing_key("");
            }

            std::unique_lock<std::mutex> lock(_mutex);
            const auto &id = msg->payload().properties().id();
            if (_active_ids.count(id))
                return false;
            // 2.判断是否需要持久化
            if (msg->payload().properties().delivery_mode() == DeliveryMode::DURABLE)
            {
                if (!_storage_ok)
                    return false;
                msg->mutable_payload()->set_valid("1");
                // 3.进行持久化存储
                bool ret = _mapper.insert(msg);
                if (ret == false)
                {
                    DLOG("持久化消息 %s 失败!", body.c_str());
                    return false;
                }
                _valid_count++; // 有效消息数量+1
                _total_count++; // 总消息数量+1
                _durable_msgs.insert(std::make_pair(msg->payload().properties().id(), msg));
            }
            // 4.内存管理
            _msgs.push_back(msg);
            _active_ids.insert(id);
            return true;
        }

        MessagePtr front(const std::string &owner)
        {
            std::lock_guard<std::mutex> lock(_mutex);
            if (_msgs.empty())
                return {};
            auto msg = _msgs.front();
            _waitack_msgs.emplace(msg->payload().properties().id(),
                                  Pending{msg, owner, _delivery_seq++});
            _msgs.pop_front();
            return msg;
        }

        bool remove(const std::string &msg_id, const std::string &owner)
        {
            std::lock_guard<std::mutex> lock(_mutex);
            const auto it = _waitack_msgs.find(msg_id);
            if (it == _waitack_msgs.end() || it->second.owner != owner)
                return false;
            auto &msg = it->second.message;
            if (msg->payload().properties().delivery_mode() == DeliveryMode::DURABLE)
            {
                // 文件没有确认删除前，不能抹掉内存中的待确认状态。
                if (!_storage_ok || !_mapper.remove(msg))
                    return false;
                _durable_msgs.erase(msg_id);
                --_valid_count;
            }
            _waitack_msgs.erase(it);
            _active_ids.erase(msg_id);
            gc();
            return true;
        }

        void requeue(const std::string &owner)
        {
            std::lock_guard<std::mutex> lock(_mutex);
            std::vector<Pending> messages;
            for (auto it = _waitack_msgs.begin(); it != _waitack_msgs.end();)
            {
                if (it->second.owner != owner)
                {
                    ++it;
                    continue;
                }
                messages.push_back(std::move(it->second));
                it = _waitack_msgs.erase(it);
            }
            // 同一消费者的未确认消息按原投递顺序放回队首。
            std::sort(messages.begin(), messages.end(),
                      [](const Pending &a, const Pending &b) { return a.seq > b.seq; });
            for (auto &item : messages)
                _msgs.push_front(std::move(item.message));
        }

        size_t getable_count()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            // 返回当前队列中可以被消费的消息数量
            return _msgs.size();
        }

        size_t total_count()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            // 返回当前队列中可以被消费的消息数量
            return _total_count;
        }

        size_t durable_count()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            // 返回当前队列中可以被消费的消息数量
            return _durable_msgs.size();
        }

        size_t waitack_count()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            // 返回当前队列中待确认的消息数量
            return _waitack_msgs.size();
        }

        void clear()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _mapper.removeMsgFile();         // 删除消息文件
            _msgs.clear();                   // 清空待推送消息链表
            _durable_msgs.clear();           // 清空持久化消息链表
            _active_ids.clear();
            _waitack_msgs.clear();           // 清空待确认消息链表
            _valid_count = _total_count = 0; // 重置消息数量
        }

    private:
        bool GCCheck()
        {
            // 消息总量>2000,有效比例<50%则需要垃圾回收
            if (_total_count > 2000 && _valid_count * 10 / _total_count < 5)
            {
                return true;
            }
            return false;
        }

        void gc()
        {
            // 1.获取垃圾回收后，有效的消息信息链表
            if (GCCheck() == false)
                return;
            std::list<MessagePtr> msgs;
            if (!_storage_ok || !_mapper.compact(msgs))
                return;
            for (auto &msg : msgs)
            {
                auto it = _durable_msgs.find(msg->payload().properties().id());
                if (it == _durable_msgs.end())
                {
                    DLOG("垃圾回收后，有一条持久化消息，在内存中没有进行管理!");
                    const auto &id = msg->payload().properties().id();
                    if (_active_ids.insert(id).second)
                    {
                        _msgs.push_back(msg);
                        _durable_msgs.emplace(id, msg);
                    }
                    continue;
                }
                // 2.更新每一条消息的实际存储位置
                it->second->set_offset(msg->offset());
                it->second->set_length(msg->length());
            }
            // 3.更新消息数量
            _valid_count = _total_count = msgs.size();
        }

    private:
        std::mutex _mutex;
        std::string _qname;
        size_t _valid_count;
        size_t _total_count;
        MessageMapper _mapper;
        bool _storage_ok = true;
        std::list<MessagePtr> _msgs;                               // 待推送消息
        std::unordered_map<std::string, MessagePtr> _durable_msgs; // 持久化消息
        struct Pending
        {
            MessagePtr message;
            std::string owner; // 本次订阅的内部标识，不使用客户端提供的标签。
            uint64_t seq;
        };
        uint64_t _delivery_seq = 0;
        std::unordered_map<std::string, Pending> _waitack_msgs;
        std::unordered_set<std::string> _active_ids;
    };

    class MessageManager
    {
    public:
        using ptr = std::shared_ptr<MessageManager>;
        MessageManager(const std::string &basedir)
            : _basedir(basedir)
        {
        }

        void clear()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            for (auto &qmsg : _queue_msgs)
            {
                qmsg.second->clear();
            }
        }

        void initQueueMessage(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it != _queue_msgs.end())
                {
                    return;
                }
                qmp = std::make_shared<QueueMessage>(_basedir, qname);
                _queue_msgs.insert(std::make_pair(qname, qmp));
            }
            qmp->recovery();
        }

        void destroyQueueMessage(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                // 防止锁冲突
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    return;
                }
                qmp = it->second;
                _queue_msgs.erase(it);
            }
            qmp->clear();
        }

        bool insert(const std::string &qname, BasicProperties *bp, const std::string &body, bool queue_is_durable)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("队列 %s 不存在，增加消息失败!", qname.c_str());
                    return false;
                }
                qmp = it->second;
            }
            return qmp->insert(bp, body, queue_is_durable);
        }

        MessagePtr front(const std::string &qname, const std::string &owner)
        {
            auto queue = findQueue(qname);
            return queue ? queue->front(owner) : MessagePtr{};
        }

        bool ack(const std::string &qname, const std::string &msg_id, const std::string &owner)
        {
            auto queue = findQueue(qname);
            return queue && queue->remove(msg_id, owner);
        }

        void requeue(const std::string &qname, const std::string &owner)
        {
            auto queue = findQueue(qname);
            if (queue)
                queue->requeue(owner);
        }

        size_t getable_count(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("确认队列%s待推送消息数量失败，没有找到队列!", qname.c_str());
                    return 0;
                }
                qmp = it->second;
            }
            return qmp->getable_count();
        }

        size_t total_count(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("确认队列%s总持久化消息数量失败，没有找到队列!", qname.c_str());
                    return 0;
                }
                qmp = it->second;
            }
            return qmp->total_count();
        }

        size_t durable_count(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("确认队列%s有效持久化消息数量失败，没有找到队列!", qname.c_str());
                    return 0;
                }
                qmp = it->second;
            }
            return qmp->durable_count();
        }

        size_t waitack_count(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("确认队列%s待确认消息数量失败，没有找到队列!", qname.c_str());
                    return 0;
                }
                qmp = it->second;
            }
            return qmp->waitack_count();
        }

    private:
        QueueMessage::ptr findQueue(const std::string &qname)
        {
            std::lock_guard<std::mutex> lock(_mutex);
            auto it = _queue_msgs.find(qname);
            return it == _queue_msgs.end() ? nullptr : it->second;
        }


        std::mutex _mutex;
        std::string _basedir;                                           // 基础目录
        std::unordered_map<std::string, QueueMessage::ptr> _queue_msgs; // 队列名称->队列对象
    };
}

#endif