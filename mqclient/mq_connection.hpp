#ifndef __M_CONNECTION_H__
#define __M_CONNECTION_H__
#include "../mqthird/muduo/protoc/codec.h"
#include "../mqthird/muduo/protoc/dispatcher.h"
#include "muduo/base/Logging.h"
#include "muduo/base/Mutex.h"
#include "muduo/net/EventLoop.h"
#include "muduo/net/TcpClient.h"
#include "muduo/net/EventLoopThread.h"
#include "muduo/base/CountDownLatch.h"
#include <atomic>

#include "mq_channel.hpp"
#include "mq_worker.hpp"

namespace MQ
{
    class Connection
    {
    public:
        using ptr = std::shared_ptr<Connection>;
        Connection(const std::string &sip, int sport, const AsyncWorker::ptr &worker)
            : _latch(1), _client(worker->loopthread.startLoop(), muduo::net::InetAddress(sip, sport), "Client"),
              _dispatcher(std::bind(&Connection::onUnknownMessage, this, std::placeholders::_1,
                                    std::placeholders::_2, std::placeholders::_3)),
              _codec(std::make_shared<ProtobufCodec>(std::bind(&ProtobufDispatcher::onProtobufMessage, &_dispatcher,
                                                               std::placeholders::_1, std::placeholders::_2, std::placeholders::_3))),
              _worker(worker),
              _channel_manager(std::make_shared<ChannelManager>())
        {

            _dispatcher.registerMessageCallback<basicCommonResponse>(std::bind(&Connection::basicResponse, this,
                                                                               std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));

            _dispatcher.registerMessageCallback<basicConsumeResponse>(std::bind(&Connection::consumeResponse, this,
                                                                                std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));

            _client.setMessageCallback(std::bind(&ProtobufCodec::onMessage, _codec.get(),
                                                 std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _client.setConnectionCallback(std::bind(&Connection::onConnection, this, std::placeholders::_1));

            _client.connect();
            _latch.wait(); // 阻塞等待，直到连接建立成功
        }
        Channel::ptr openChannel()
        {
            Channel::ptr channel = _channel_manager->create(_conn, _codec);
            bool ret = channel->openChannel();
            if (ret == false)
            {
                DLOG("打开信道失败！");
                return Channel::ptr();
            }
            return channel;
        }
        void closeChannel(const Channel::ptr &channel)
        {
            channel->closeChannel();
            _channel_manager->remove(channel->cid());
        }
        
        // 关闭连接（在析构前调用，确保TcpClient正确关闭）
        // 注意：必须在EventLoop线程还在运行时调用
        void disconnect()
        {
            // 防止重复调用
            bool expected = false;
            if (!_disconnected.compare_exchange_strong(expected, true))
            {
                return;  // 已经断开过了
            }
            
            // 简化断开逻辑：直接调用disconnect，Muduo会处理线程安全问题
            // 注意：disconnect()应该在EventLoop线程中调用，但Muduo内部会处理
            try {
                // 先关闭连接（如果还连接着）
                muduo::net::TcpConnectionPtr conn = _conn;
                if (conn && conn->connected())
                {
                    // shutdown需要在EventLoop线程中执行
                    muduo::net::EventLoop* loop = _client.getLoop();
                    if (loop)
                    {
                        // 使用runInLoop确保在正确的线程中执行
                        // 注意：这里不捕获this，而是捕获conn的副本
                        loop->runInLoop([conn]() {
                            if (conn && conn->connected())
                            {
                                conn->shutdown();
                            }
                        });
                    }
                }
                
                // disconnect()会处理连接关闭，Muduo内部会确保线程安全
                _client.disconnect();
                
                // 等待连接关闭完成
                std::this_thread::sleep_for(std::chrono::milliseconds(500));
            } catch (...) {
                // 忽略所有错误，避免崩溃
            }
        }
        
        // 析构函数
        // 注意：不要在析构函数中调用disconnect，因为EventLoop可能已经停止
        // 应该在测试代码中显式调用disconnect
        ~Connection()
        {
            // 不调用disconnect，让TcpClient自然析构
            // Muduo的TcpClient析构函数会处理连接关闭
        }

    private:
        void basicResponse(const muduo::net::TcpConnectionPtr &conn, const basicCommonResponsePtr &message, muduo::Timestamp)
        {
            // 1. 找到信道
            Channel::ptr channel = _channel_manager->get(message->cid());
            if (channel.get() == nullptr)
            {
                DLOG("未找到信道信息！");
                return;
            }
            // 2. 将得到的响应对象，添加到信道的基础响应hash_map中
            channel->putBasicResponse(message);
        }
        void consumeResponse(const muduo::net::TcpConnectionPtr &conn, const basicConsumeResponsePtr &message, muduo::Timestamp)
        {
            // 1. 找到信道
            Channel::ptr channel = _channel_manager->get(message->cid());
            if (channel.get() == nullptr)
            {
                DLOG("未找到信道信息！");
                return;
            }
            // 2. 封装异步任务（消息处理任务），抛入线程池
            _worker->pool.push([channel, message]()
                               { channel->consume(message); });
        }
        
        void onUnknownMessage(const muduo::net::TcpConnectionPtr &conn, const MessagePtr &message, muduo::Timestamp)
        {
            LOG_INFO << "onUnknownMessage: " << message->GetTypeName();
            conn->shutdown();
        }
        void onConnection(const muduo::net::TcpConnectionPtr &conn)
        {
            if (conn->connected())
            {
                _latch.countDown(); // 唤醒主线程中的阻塞
                _conn = conn;
            }
            else
            {
                // 连接关闭时的操作
                _conn.reset();
            }
        }

    private:
        muduo::CountDownLatch _latch;       // 实现同步的
        muduo::net::TcpConnectionPtr _conn; // 客户端对应的连接
        muduo::net::TcpClient _client;      // 客户端
        ProtobufDispatcher _dispatcher;     // 请求分发器
        ProtobufCodecPtr _codec;            // 协议处理器

        AsyncWorker::ptr _worker;
        ChannelManager::ptr _channel_manager;
        std::atomic<bool> _disconnected{false};  // 标记是否已断开连接
    };
}

#endif