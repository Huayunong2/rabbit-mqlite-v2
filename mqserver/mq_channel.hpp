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
            if (name.empty() || name == "." || name == ".." || name.find_first_not_of(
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
            _cmp->destroyQueueConsumer(req->queue_name());
            _host->deleteQueue(req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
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

        // 消息的发布
        void basicPublish(const basicPublishRequestPtr &req)
        {
            // 1.判断交换机是否存在
            auto ep = _host->selectExchange(req->exchange_name());
            if (ep.get() == nullptr)
            {
                return basicResponse(false, req->rid(), req->cid());
            }
            // 2.进行交换路由，判断消息可以发布到交换机绑定的哪个队列中
            MsgQueueBindingMap mqbm = _host->exchangeBindings(req->exchange_name());

            BasicProperties *properties = nullptr;

            // 防止properties为空
            std::string routing_key;
            if (req->has_properties())
            {
                properties = req->mutable_properties();
                routing_key = properties->routing_key();
            }

            bool routed = false;
            bool ok = true;
            for (const auto &binding : mqbm)
            {
                if (!Router::route(ep->type, routing_key, binding.second->binding_key))
                    continue;
                routed = true;
                if (_host->basicPublish(binding.first, properties, req->body()))
                    schedule(_conn->getLoop(), _host, _cmp, binding.first);
                else
                    ok = false;
            }
            // 广播可能部分成功，不回滚已经入队的消息。
            basicResponse(routed && ok, req->rid(), req->cid());
        }

        void basicAck(const basicAckRequestPtr &req)
        {
            const bool ok = _consumer && !_consumer->auto_ack &&
                            _consumer->qname == req->queue_name() &&
                            _host->basicAck(req->queue_name(), req->message_id(), _consumer->owner);
            basicResponse(ok, req->rid(), req->cid());
            if (ok && _consumer->pending-- == Consumer::kPrefetch)
                schedule(_conn->getLoop(), _host, _cmp, _consumer->qname);
        }

        void basicConsume(const basicConsumeRequestPtr &req)
        {
            if (_consumer || req->consumer_tag().empty() || !_host->existsQueue(req->queue_name()))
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
                schedule(_conn->getLoop(), _host, _cmp, _consumer->qname);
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
            _host->requeue(consumer->qname, consumer->owner);
            if (!_cmp->empty(consumer->qname))
                schedule(_conn->getLoop(), _host, _cmp, consumer->qname);
        }

        static void schedule(muduo::net::EventLoop *loop, const VirtualHost::ptr &host,
                             const ConsumerManager::ptr &consumers, const std::string &queue)
        {
            if (!consumers->markScheduled(queue))
                return;
            loop->queueInLoop([loop, host, consumers, queue] {
                consumers->clearScheduled(queue);
                // 控制每轮的投递量，不让积压队列长期占用 I/O 线程。
                constexpr size_t kBatch = 64;
                const auto count = std::min(host->readyCount(queue), size_t{kBatch});
                for (size_t i = 0; i < count; ++i)
                {
                    auto consumer = consumers->choose(queue);
                    if (!consumer)
                        return;
                    auto msg = host->basicConsume(queue, consumer->owner);
                    if (!msg)
                        return;
                    const auto &payload = msg->payload();
                    consumer->callback(consumer->tag, &payload.properties(), payload.body());
                    if (!consumer->auto_ack)
                        ++consumer->pending;
                    else if (!host->basicAck(queue, payload.properties().id(), consumer->owner))
                        ELOG("队列 %s 自动确认失败: %s", queue.c_str(), payload.properties().id().c_str());
                }
                if (count == kBatch)
                    schedule(loop, host, consumers, queue);
            });
        }

        void basicResponse(bool ok, const std::string &rid, const std::string &cid)
        {
            basicCommonResponse resp;
            resp.set_rid(rid);
            resp.set_cid(cid);
            resp.set_ok(ok);
            _codec->send(_conn, resp);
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