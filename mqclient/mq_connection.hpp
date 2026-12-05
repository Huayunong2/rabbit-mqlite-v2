#ifndef __M_CONNECTION_H__
#define __M_CONNECTION_H__
#include <muduo/net/TcpClient.h>
#include <stdexcept>

#include "mq_channel.hpp"
#include "mq_worker.hpp"

namespace MQ
{
    class Connection
    {
        struct State
        {
            std::mutex mutex;
            std::condition_variable changed;
            bool closed = false;
            muduo::net::TcpConnectionPtr conn;
            ChannelManager channels;
            ProtobufDispatcher dispatcher{[](const muduo::net::TcpConnectionPtr &c,
                                              const std::shared_ptr<google::protobuf::Message> &,
                                              muduo::Timestamp) { c->shutdown(); }};
            ProtobufCodecPtr codec;

            void close()
            {
                std::lock_guard<std::mutex> lock(mutex);
                closed = true;
                conn.reset();
                channels.transportClosed();
                changed.notify_all();
            }
        };

    public:
        using ptr = std::shared_ptr<Connection>;

        Connection(const std::string &ip, int port, const AsyncWorker::ptr &worker)
            : _worker(worker), _state(std::make_shared<State>()),
              _client(std::make_shared<muduo::net::TcpClient>(
                  worker->loop(), muduo::net::InetAddress(ip, port), "MQClient"))
        {
            const std::weak_ptr<State> weak = _state;
            _state->codec = std::make_shared<ProtobufCodec>(
                [weak](const muduo::net::TcpConnectionPtr &conn,
                       const std::shared_ptr<google::protobuf::Message> &msg, muduo::Timestamp ts) {
                    if (auto state = weak.lock())
                        state->dispatcher.onProtobufMessage(conn, msg, ts);
                });
            _state->dispatcher.registerMessageCallback<basicCommonResponse>(
                [weak](const muduo::net::TcpConnectionPtr &, const basicCommonResponsePtr &res, muduo::Timestamp) {
                    if (auto state = weak.lock())
                        if (auto channel = state->channels.get(res->cid()))
                            channel->putBasicResponse(res);
                });
            _state->dispatcher.registerMessageCallback<basicConsumeResponse>(
                [weak, pool = &_worker->pool](const muduo::net::TcpConnectionPtr &,
                                              const basicConsumeResponsePtr &res, muduo::Timestamp) {
                    if (auto state = weak.lock())
                        if (auto channel = state->channels.get(res->cid()))
                            pool->push([channel, res] { channel->consume(res); });
                });
            _client->setMessageCallback([codec = _state->codec](const muduo::net::TcpConnectionPtr &conn,
                                                                muduo::net::Buffer *buf, muduo::Timestamp ts) {
                codec->onMessage(conn, buf, ts);
            });
            _client->setConnectionCallback([weak](const muduo::net::TcpConnectionPtr &conn) {
                if (auto state = weak.lock())
                {
                    if (!conn->connected())
                    {
                        state->close();
                        return;
                    }
                    conn->setTcpNoDelay(true);
                    std::lock_guard<std::mutex> lock(state->mutex);
                    if (state->closed)
                        conn->forceClose();
                    else
                        state->conn = conn;
                    state->changed.notify_all();
                }
            });
            _client->connect();

            std::unique_lock<std::mutex> lock(_state->mutex);
            _state->changed.wait_for(lock, std::chrono::seconds(3), [this] {
                return _state->conn || _state->closed;
            });
            if (!_state->conn)
            {
                lock.unlock();
                stopClient();
                throw std::runtime_error("连接消息队列超时或已断开");
            }
        }

        Connection(const Connection &) = delete;
        Connection &operator=(const Connection &) = delete;

        ~Connection() { stopClient(); }

        Channel::ptr openChannel()
        {
            Channel::ptr channel;
            {
                std::lock_guard<std::mutex> lock(_state->mutex);
                if (!_state->conn)
                    return {};
                channel = _state->channels.create(_state->conn, _state->codec);
            }
            if (channel->openChannel())
                return channel;
            _state->channels.remove(channel->cid());
            return {};
        }

        void closeChannel(const Channel::ptr &channel)
        {
            if (channel)
            {
                channel->closeChannel();
                channel->transportClosed();
                _state->channels.remove(channel->cid());
            }
        }

        void disconnect()
        {
            _state->close();
            _worker->loop()->runInLoop([client = _client] {
                client->stop();
                if (auto conn = client->connection())
                    conn->forceClose();
            });
        }

    private:
        void stopClient()
        {
            _state->close();
            // TcpClient 在 I/O 线程析构，避免与连接关闭回调并发。
            auto stopped = std::make_shared<std::promise<void>>();
            auto done = stopped->get_future();
            auto loop = _worker->loop();
            loop->runInLoop([client = std::move(_client), stopped, loop]() mutable {
                client->stop();
                if (auto conn = client->connection())
                    conn->forceClose();
                loop->queueInLoop([client = std::move(client), stopped, loop]() mutable {
                    // forceClose 之后还会排入 connectDestroyed，等它移除 I/O 监听。
                    loop->queueInLoop([client = std::move(client), stopped]() mutable {
                        client.reset();
                        stopped->set_value();
                    });
                });
            });
            if (!loop->isInLoopThread())
                done.wait();
        }

        AsyncWorker::ptr _worker;
        std::shared_ptr<State> _state;
        std::shared_ptr<muduo::net::TcpClient> _client;
    };
}

#endif
