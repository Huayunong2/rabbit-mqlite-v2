#ifndef __M_CHANNEL_H__
#define __M_CHANNEL_H__
#include <chrono>
#include <iostream>
#include <condition_variable>
#include <unordered_map>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/EventLoop.h>
#include "../mqthird/muduo/protoc/codec.h"
#include "../mqthird/muduo/protoc/dispatcher.h"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include "../mqcommon/mq_proto.pb.h"
#include "mq_consumer.hpp"

namespace MQ
{
    using ProtobufCodecPtr = std::shared_ptr<ProtobufCodec>;
    using basicConsumeResponsePtr = std::shared_ptr<basicConsumeResponse>;
    using basicCommonResponsePtr = std::shared_ptr<basicCommonResponse>;
    class Channel
    {
    public:
        using ptr = std::shared_ptr<Channel>;
        Channel(const muduo::net::TcpConnectionPtr &conn, const ProtobufCodecPtr &codec)
            : _cid(UUIDHelper::uuid()),
              _conn(conn),
              _codec(codec)
        {
        }

        std::string cid() { return _cid; }

        bool openChannel()
        {
            std::string rid = UUIDHelper::uuid();
            openChannelRequest req;
            req.set_rid(rid);
            req.set_cid(_cid);
            return request(req);
        }

        bool closeChannel()
        {
            std::string rid = UUIDHelper::uuid();
            closeChannelRequest req;
            req.set_rid(rid);
            req.set_cid(_cid);
            return request(req);
        }

        bool declareExchange(
            const std::string &name,
            ExchangeType type,
            bool durable,
            bool auto_delete,
            google::protobuf::Map<std::string, std::string> &args)
        {
            // 构造一个声明虚拟机的请求对象
            std::string rid = UUIDHelper::uuid();
            declareExchangeRequest req;
            req.set_rid(rid);
            req.set_cid(_cid);
            req.set_exchange_name(name);
            req.set_exchange_type(type);
            req.set_durable(durable);
            req.set_auto_delete(auto_delete);
            *req.mutable_args() = args;
            return request(req);
        }

        bool deleteExchange(const std::string &name)
        {
            std::string rid = UUIDHelper::uuid();
            deleteExchangeRequest req;
            req.set_rid(rid);
            req.set_cid(_cid);
            req.set_exchange_name(name);
            return request(req);
        }

        bool declareQueue(
            const std::string &qname,
            bool qdurable,
            bool qexclusive,
            bool qauto_delete,
            google::protobuf::Map<std::string, std::string> &qargs)
        {
            std::string rid = UUIDHelper::uuid();
            declareQueueRequest req;
            req.set_rid(rid);
            req.set_cid(_cid);
            req.set_queue_name(qname);
            req.set_durable(qdurable);
            req.set_auto_delete(qauto_delete);
            req.set_exclusive(qexclusive);
            *req.mutable_args() = qargs;
            return request(req);
        }

        bool deleteQueue(const std::string &qname)
        {
            std::string rid = UUIDHelper::uuid();
            deleteQueueRequest req;
            req.set_rid(rid);
            req.set_cid(_cid);
            req.set_queue_name(qname);
            return request(req);
        }

        bool queueBind(
            const std::string &ename,
            const std::string &qname,
            const std::string &key)
        {
            std::string rid = UUIDHelper::uuid();
            queueBindRequest req;
            req.set_rid(rid);
            req.set_cid(_cid);
            req.set_exchange_name(ename);
            req.set_queue_name(qname);
            req.set_binding_key(key);
            return request(req);
        }

        bool queueUnBind(const std::string &ename, const std::string &qname)
        {
            std::string rid = UUIDHelper::uuid();
            queueUnBindRequest req;
            req.set_rid(rid);
            req.set_cid(_cid);
            req.set_exchange_name(ename);
            req.set_queue_name(qname);
            return request(req);
        }

        bool basicPublish(const std::string &exchange, const BasicProperties *bp, const std::string &body)
        {
            return publishStatus(exchange, bp, body) == RESULT_OK;
        }

        ResultCode publishStatus(const std::string &exchange, const BasicProperties *bp,
                                 const std::string &body)
        {
            basicPublishRequest req;
            req.set_rid(UUIDHelper::uuid());
            req.set_cid(_cid);
            req.set_body(body);
            req.set_exchange_name(exchange);
            if (bp)
            {
                *req.mutable_properties() = *bp;
                req.mutable_properties()->clear_delivery_tag();
            }
            return responseCode(response(req));
        }

        bool basicAck(const BasicProperties &delivery)
        {
            return ackStatus(delivery.id(), delivery.delivery_tag()) == RESULT_OK;
        }

        ResultCode ackStatus(const std::string &msgid, uint64_t delivery_tag)
        {
            auto consumer = currentConsumer();
            if (!consumer || consumer->auto_ack)
                return RESULT_INVALID;
            basicAckRequest req;
            req.set_rid(UUIDHelper::uuid());
            req.set_cid(_cid);
            req.set_queue_name(consumer->qname);
            req.set_message_id(msgid);
            req.set_delivery_tag(delivery_tag);
            return responseCode(response(req));
        }

        ResultCode rejectStatus(const BasicProperties &delivery, bool requeue = true)
        {
            auto consumer = currentConsumer();
            if (!consumer || consumer->auto_ack)
                return RESULT_INVALID;
            basicRejectRequest req;
            req.set_rid(UUIDHelper::uuid());
            req.set_cid(_cid);
            req.set_queue_name(consumer->qname);
            req.set_message_id(delivery.id());
            req.set_delivery_tag(delivery.delivery_tag());
            req.set_requeue(requeue);
            return responseCode(response(req));
        }

        bool consumeDeadLetters(const std::string &tag, const std::string &queue,
                                const ConsumerCallback &cb)
        {
            return basicConsume(tag, queue, false, cb, true);
        }

        bool queueStats(const std::string &name, QueueStats &stats)
        {
            queueStatsRequest req;
            req.set_rid(UUIDHelper::uuid());
            req.set_cid(_cid);
            req.set_queue_name(name);
            auto reply = response(req);
            if (!reply || !reply->ok() || !reply->has_stats())
                return false;
            stats = reply->stats();
            return true;
        }

        bool basicCancel()
        {
            std::lock_guard<std::mutex> operation(_subscription_mutex);
            auto consumer = currentConsumer();
            if (!consumer)
                return false;
            basicCancelRequest req;
            req.set_rid(UUIDHelper::uuid());
            req.set_cid(_cid);
            req.set_queue_name(consumer->qname);
            req.set_consumer_tag(consumer->tag);
            if (!request(req))
                return false;
            std::lock_guard<std::mutex> lock(_mutex);
            _consumer.reset();
            return true;
        }

        bool basicConsume(const std::string &consumer_tag, const std::string &queue_name,
                          bool auto_ack, const ConsumerCallback &cb, bool dead = false)
        {
            std::lock_guard<std::mutex> operation(_subscription_mutex);
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (_consumer || _closed || !cb)
                    return false;
                // 订阅回包和第一条消息可能连着到，先准备本地回调。
                _consumer = std::make_shared<Consumer>(consumer_tag, queue_name, auto_ack, cb);
            }
            basicConsumeRequest req;
            req.set_rid(UUIDHelper::uuid());
            req.set_cid(_cid);
            req.set_queue_name(queue_name);
            req.set_consumer_tag(consumer_tag);
            req.set_auto_ack(auto_ack);
            req.set_dead_letter(dead);
            if (request(req))
                return true;
            std::lock_guard<std::mutex> lock(_mutex);
            _consumer.reset();
            return false;
        }

        void putBasicResponse(const basicCommonResponsePtr &resp)
        {
            std::lock_guard<std::mutex> lock(_mutex);
            auto it = _basic_resp.find(resp->rid());
            if (it != _basic_resp.end())
            {
                it->second = resp;
                _cv.notify_all();
            }
        }

        void consume(const basicConsumeResponsePtr &resp)
        {
            auto consumer = currentConsumer();
            if (consumer && consumer->tag == resp->consumer_tag())
                consumer->callback(resp->consumer_tag(), &resp->properties(), resp->body());
        }

        void transportClosed()
        {
            std::lock_guard<std::mutex> lock(_mutex);
            _closed = true;
            _conn.reset();
            _consumer.reset();
            _cv.notify_all();
        }

    private:
        Consumer::ptr currentConsumer()
        {
            std::lock_guard<std::mutex> lock(_mutex);
            return _consumer;
        }

        static ResultCode responseCode(const basicCommonResponsePtr &reply)
        {
            if (!reply)
                return RESULT_TRANSPORT_ERROR;
            if (reply->code() != RESULT_UNSPECIFIED)
                return reply->code();
            return reply->ok() ? RESULT_OK : RESULT_INVALID;
        }

        template <typename Request>
        bool request(const Request &req)
        {
            return responseCode(response(req)) == RESULT_OK;
        }

        template <typename Request>
        basicCommonResponsePtr response(const Request &req)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            if (_closed || _conn->getLoop()->isInLoopThread())
                return {};
            _basic_resp.emplace(req.rid(), nullptr);
            // Muduo 的连接状态只在它自己的 I/O 线程读取。
            _conn->getLoop()->queueInLoop([conn = _conn, codec = _codec, req] {
                if (conn->connected())
                    codec->send(conn, req);
            });
            _cv.wait_for(lock, std::chrono::seconds(3), [this, &req] {
                return _closed || _basic_resp.at(req.rid()) != nullptr;
            });
            auto resp = std::move(_basic_resp.at(req.rid()));
            _basic_resp.erase(req.rid());
            return resp;
        }

    private:
        std::string _cid;
        muduo::net::TcpConnectionPtr _conn;
        ProtobufCodecPtr _codec;
        Consumer::ptr _consumer;
        std::mutex _mutex;
        std::mutex _subscription_mutex;
        bool _closed = false;
        std::condition_variable _cv;
        std::unordered_map<std::string, basicCommonResponsePtr> _basic_resp;
    };

    class ChannelManager
    {
    public:
        using ptr = std::shared_ptr<ChannelManager>;
        ChannelManager() {}

        Channel::ptr create(const muduo::net::TcpConnectionPtr &conn,
                            const ProtobufCodecPtr &codec)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto channel = std::make_shared<Channel>(conn, codec);
            _channels.insert(std::make_pair(channel->cid(), channel));
            return channel;
        }

        void remove(const std::string &cid)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _channels.erase(cid);
        }

        void transportClosed()
        {
            std::lock_guard<std::mutex> lock(_mutex);
            for (const auto &entry : _channels)
                entry.second->transportClosed();
            _channels.clear();
        }

        Channel::ptr get(const std::string &cid)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _channels.find(cid);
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