#ifndef __M_CHANNEL_H__
#define __M_CHANNEL_H__
#include <muduo/net/TcpConnection.h>
#include "../mqthird/muduo/protoc/codec.h"
#include "../mqthird/muduo/protoc/dispatcher.h"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"

#include <muduo/net/EventLoop.h>
#include "../mqcommon/mq_proto.pb.h"
#include "mq_consumer.hpp"
#include "mq_host.hpp"
#include "mq_router.hpp"

namespace MQ
{
    using ProtobufCodecPtr = std::shared_ptr<ProtobufCodec>;
    using openChannelRequestPtr = std::shared_ptr<openChannelRequest>;
    using closeChannelRequestPtr = std::shared_ptr<closeChannelRequest>;
    using declareExchangeRequestPtr = std::shared_ptr<declareExchangeRequest>;
    using deleteExchangeRequestPtr = std::shared_ptr<deleteExchangeRequest>;
    using declareQueueRequestPtr = std::shared_ptr<declareQueueRequest>;
    using deleteQueueRequestPtr = std::shared_ptr<deleteQueueRequest>;
    using queueBindRequestPtr = std::shared_ptr<queueBindRequest>;
    using queueUnBindRequestPtr = std::shared_ptr<queueUnBindRequest>;
    using basicPublishRequestPtr = std::shared_ptr<basicPublishRequest>;
    using basicAckRequestPtr = std::shared_ptr<basicAckRequest>;
    using basicConsumeRequestPtr = std::shared_ptr<basicConsumeRequest>;
    using basicCancelRequestPtr = std::shared_ptr<basicCancelRequest>;

    class Channel
    {
    public:
        using ptr = std::shared_ptr<Channel>;
        Channel(const std::string &id,
                const VirtualHost::ptr &host,
                const ConsumerManager::ptr &cmp,
                const ProtobufCodecPtr &codec,
                const muduo::net::TcpConnectionPtr &conn)
            : _cid(id), _host(host), _cmp(cmp), _codec(codec), _conn(conn)
        {
            DLOG("new channel %s", _cid.c_str());
        }
        ~Channel() { stopConsumer(); }

        // 交换机的声明与删除
        void declareExchange(const declareExchangeRequestPtr &req)
        {
            if (req->exchange_name().empty() ||
                (req->exchange_type() != DIRECT && req->exchange_type() != FANOUT && req->exchange_type() != TOPIC))
                return basicResponse(false, req->rid(), req->cid());
            bool ret = _host->declareExchange(req->exchange_name(),
                                              req->exchange_type(), req->durable(),
                                              req->auto_delete(), req->args());
            return basicResponse(ret, req->rid(), req->cid());
        }

        void deleteExchange(const deleteExchangeRequestPtr &req)
        {
            _host->deleteExchange(req->exchange_name());
            return basicResponse(true, req->rid(), req->cid());
        }

        // 队列的声明与删除
        void declareQueue(const declareQueueRequestPtr &req)
        {
            const auto &name = req->queue_name();
            if (name.empty() || name.size() > 128 || name == "." || name == ".." || name.find_first_not_of(
                    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != std::string::npos)
                return basicResponse(false, req->rid(), req->cid());
            bool ret = _host->declareQueue(req->queue_name(), req->durable(), req->exclusive(), req->auto_delete(), req->args());
            if (ret == false)
            {
                return basicResponse(false, req->rid(), req->cid());
            }
            _cmp->InitQueueConsumer(req->queue_name()); // 初始化队列的消费者管理句柄
            return basicResponse(true, req->rid(), req->cid());
        }

        void deleteQueue(const deleteQueueRequestPtr &req)
        {
            const auto code = _host->deleteQueue(req->queue_name());
            if (code == RESULT_OK)
                _cmp->destroyQueueConsumer(req->queue_name());
            sendResult(_conn, _codec, req->rid(), req->cid(), code);
        }

        // 队列的绑定与解除
        void queueBind(const queueBindRequestPtr &req)
        {
            bool ret = _host->bind(req->exchange_name(), req->queue_name(), req->binding_key());
            return basicResponse(ret, req->rid(), req->cid());
        }

        void queueUnBind(const queueUnBindRequestPtr &req)
        {
            _host->unBind(req->exchange_name(), req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }

        void basicPublish(const basicPublishRequestPtr &req)
        {
            if (req->body().size() > 4 * 1024 * 1024 ||
                (req->has_properties() &&
                 (req->properties().id().size() > 256 || req->properties().routing_key().size() > 255)))
                return sendResult(_conn, _codec, req->rid(), _cid, RESULT_INVALID);
            const auto exchange = _host->selectExchange(req->exchange_name());
            if (!exchange)
                return sendResult(_conn, _codec, req->rid(), _cid, RESULT_NOT_FOUND);

            const auto bp = req->has_properties() ? &req->properties() : nullptr;
            const auto key = bp ? bp->routing_key() : std::string{};
            std::vector<std::string> targets;
            for (const auto &binding : _host->exchangeBindings(req->exchange_name()))
                if (Router::route(exchange->type, key, binding.second->binding_key))
                    targets.push_back(binding.first);
            if (targets.empty())
                return sendResult(_conn, _codec, req->rid(), _cid, RESULT_NO_ROUTE);

            struct Outcome
            {
                size_t left, sent = 0;
                ResultCode error = RESULT_OK;
            };
            auto result = std::make_shared<Outcome>();
            result->left = targets.size();
            auto loop = _conn->getLoop();
            for (const auto &name : targets)
            {
                _host->publish(loop, name, bp, req->body(),
                    [loop, host = _host, cmp = _cmp, conn = _conn, codec = _codec,
                     rid = req->rid(), cid = _cid, result, name](ResultCode code) {
                        if (code == RESULT_OK)
                        {
                            ++result->sent;
                            schedule(loop, host, cmp, name);
                        }
                        else if (result->error == RESULT_OK)
                            result->error = code;
                        if (--result->left == 0)
                        {
                            const auto status = result->sent && result->error != RESULT_OK
                                ? RESULT_PARTIAL : result->error;
                            sendResult(conn, codec, rid, cid, status);
                        }
                    });
            }
        }

        void basicAck(const basicAckRequestPtr &req)
        {
            auto queue = _host->queue(req->queue_name());
            if (!_consumer || _consumer->auto_ack || _consumer->qname != req->queue_name() || !queue)
                return sendResult(_conn, _codec, req->rid(), _cid, RESULT_STALE_ACK);

            auto loop = _conn->getLoop();
            queue->ack(loop, req->message_id(), _consumer, req->delivery_tag(),
                [loop, host = _host, cmp = _cmp, conn = _conn, codec = _codec, consumer = _consumer,
                 name = req->queue_name(), rid = req->rid(), cid = _cid](ResultCode code) {
                    sendResult(conn, codec, rid, cid, code);
                    if (code == RESULT_OK && consumer->pending == Consumer::kPrefetch - 1)
                        if (auto queue = host->queue(name))
                            if (queue->ready(consumer->dead_letter))
                                schedule(loop, host, cmp, name, consumer->dead_letter);
                });
        }

        void basicReject(const std::shared_ptr<basicRejectRequest> &req)
        {
            auto queue = _host->queue(req->queue_name());
            if (!_consumer || _consumer->qname != req->queue_name() || !queue)
                return sendResult(_conn, _codec, req->rid(), _cid, RESULT_STALE_ACK);
            auto loop = _conn->getLoop();
            queue->reject(loop, req->message_id(), _consumer, req->delivery_tag(), req->requeue(),
                [loop, host = _host, cmp = _cmp, conn = _conn, codec = _codec,
                 name = req->queue_name(), rid = req->rid(), cid = _cid](ResultCode code) {
                    sendResult(conn, codec, rid, cid, code);
                    if (code == RESULT_OK)
                        if (auto queue = host->queue(name))
                        {
                            if (queue->ready())
                                schedule(loop, host, cmp, name);
                            if (queue->ready(true))
                                schedule(loop, host, cmp, name, true);
                        }
                });
        }

        void queueStats(const std::shared_ptr<queueStatsRequest> &req)
        {
            auto queue = _host->queue(req->queue_name());
            if (!queue)
                return sendResult(_conn, _codec, req->rid(), _cid, RESULT_NOT_FOUND);
            const auto stats = queue->stats();
            sendResult(_conn, _codec, req->rid(), _cid, RESULT_OK, &stats);
        }

        void basicConsume(const basicConsumeRequestPtr &req)
        {
            if (_consumer || req->consumer_tag().empty() || !_host->existsQueue(req->queue_name()) ||
                (req->dead_letter() && req->auto_ack()))
                return basicResponse(false, req->rid(), req->cid());

            // 回调不依赖信道对象；确认订阅后再投递已有消息。
            auto cb = [conn = _conn, cid = _cid, codec = _codec](
                const std::string &tag, const BasicProperties *bp, const std::string &body)
            {
                basicConsumeResponse resp;
                resp.set_cid(cid);
                resp.set_body(body);
                resp.set_consumer_tag(tag);
                *resp.mutable_properties() = *bp;
                codec->send(conn, resp);
            };
            _consumer = _cmp->create(req->consumer_tag(), req->queue_name(), req->auto_ack(), cb);
            basicResponse(static_cast<bool>(_consumer), req->rid(), req->cid());
            if (_consumer)
            {
                _consumer->dead_letter = req->dead_letter();
                _consumer->writable = [conn = _conn] {
                    return conn->connected() && conn->outputBuffer()->readableBytes() < 8 * 1024 * 1024;
                };
                schedule(_conn->getLoop(), _host, _cmp, _consumer->qname, _consumer->dead_letter);
            }
        }

        void basicCancel(const basicCancelRequestPtr &req)
        {
            const bool ok = _consumer && _consumer->tag == req->consumer_tag() &&
                            _consumer->qname == req->queue_name();
            if (ok)
                stopConsumer();
            basicResponse(ok, req->rid(), req->cid());
        }

    private:
        void stopConsumer()
        {
            if (!_consumer)
                return;
            auto consumer = std::move(_consumer);
            _cmp->remove(consumer);
            if (auto queue = _host->queue(consumer->qname))
                queue->requeue(_conn->getLoop(), consumer);
            if (!_cmp->empty(consumer->qname, consumer->dead_letter))
                schedule(_conn->getLoop(), _host, _cmp, consumer->qname, consumer->dead_letter);
        }

    public:
        static void schedule(muduo::net::EventLoop *loop, const VirtualHost::ptr &host,
                             const ConsumerManager::ptr &consumers, const std::string &name,
                             bool dead = false)
        {
            // 队列名不含 '/'，死信视图与普通视图可各挂一个投递任务。
            const auto key = dead ? name + "/" : name;
            if (!consumers->markScheduled(key))
                return;
            loop->queueInLoop([loop, host, consumers, name, key, dead] {
                consumers->clearScheduled(key);
                auto queue = host->queue(name);
                if (!queue)
                    return;
                constexpr size_t kBatch = 64;
                const auto count = std::min(queue->ready(dead), size_t{kBatch});
                for (size_t i = 0; i < count; ++i)
                {
                    auto consumer = consumers->choose(name, dead);
                    if (!consumer)
                        return;
                    auto delivery = queue->take(consumer);
                    if (!delivery.message)
                        return;
                    const auto &payload = delivery.message->payload();
                    auto properties = payload.properties();
                    properties.set_delivery_tag(delivery.tag);
                    consumer->callback(consumer->tag, &properties, payload.body());
                    if (consumer->auto_ack)
                    {
                        queue->ack(loop, properties.id(), consumer, delivery.tag,
                            [loop, host, consumers, name, consumer](ResultCode code) {
                                if (code == RESULT_OK && consumer->pending == Consumer::kPrefetch - 1)
                                    if (auto queue = host->queue(name))
                                        if (queue->ready())
                                            schedule(loop, host, consumers, name);
                            });
                    }
                }
                if (count == kBatch)
                    schedule(loop, host, consumers, name, dead);
            });
        }

    private:
        static void sendResult(const muduo::net::TcpConnectionPtr &conn, const ProtobufCodecPtr &codec,
                               const std::string &rid, const std::string &cid, ResultCode code,
                               const QueueStats *stats = nullptr)
        {
            if (!conn->connected())
                return;
            basicCommonResponse resp;
            resp.set_rid(rid);
            resp.set_cid(cid);
            resp.set_ok(code == RESULT_OK);
            resp.set_code(code);
            if (stats)
                *resp.mutable_stats() = *stats;
            codec->send(conn, resp);
        }

        void basicResponse(bool ok, const std::string &rid, const std::string &cid)
        {
            sendResult(_conn, _codec, rid, cid, ok ? RESULT_OK : RESULT_INVALID);
        }

    private:
        std::string _cid;
        Consumer::ptr _consumer;
        muduo::net::TcpConnectionPtr _conn;
        ProtobufCodecPtr _codec;
        ConsumerManager::ptr _cmp;
        VirtualHost::ptr _host;
    };

    class ChannelManager
    {
    public:
        using ptr = std::shared_ptr<ChannelManager>;
        ChannelManager() {}
        bool openChannel(const std::string &id,
                         const VirtualHost::ptr &host,
                         const ConsumerManager::ptr &cmp,
                         const ProtobufCodecPtr &codec,
                         const muduo::net::TcpConnectionPtr &conn)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _channels.find(id);
            if (it != _channels.end())
            {
                DLOG("信道：%s 已经存在!", id.c_str());
                return false;
            }
            auto channel = std::make_shared<Channel>(id, host, cmp, codec, conn);
            _channels.insert(std::make_pair(id, channel));
            return true;
        }
        void closeChannel(const std::string &id)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _channels.erase(id);
        }
        Channel::ptr getChannel(const std::string &id)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _channels.find(id);
            if (it == _channels.end())
            {
                return Channel::ptr();
            }
            return it->second;
        }

    private:
        std::mutex _mutex;
        std::unordered_map<std::string, Channel::ptr> _channels;
    };
}

#endif