#ifndef __M_BROKER_H__
#define __M_BROKER_H__
#include "../mqthird/muduo/protoc/codec.h"
#include "../mqthird/muduo/protoc/dispatcher.h"
#include <muduo/base/Logging.h>
#include <muduo/base/Mutex.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpServer.h>
#include "../mqcommon/mq_msg.pb.h"
#include "../mqcommon/mq_proto.pb.h"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"  // 包含存储接口定义
#include "mq_connection.hpp"
#include "mq_consumer.hpp"
#include "mq_host.hpp"

namespace MQ
{
#define DBFILE "/meta.db"
#define HOSTNAME "MyVirtualHost"
    class Server
    {
    public:
        typedef std::shared_ptr<google::protobuf::Message> MessagePtr;
        
        /**
         * @brief 构造函数（使用多态存储接口）
         * @param port 服务器监听端口
         * @param basedir 基础目录（用于消息存储）
         * @param storage_type 存储类型（SQLITE 或 REDIS）
         * @param connection_string 连接字符串
         *   - SQLite: 数据库文件路径，如 "./data/mq.db"
         *   - Redis: "host:port:db_index" 或 "host:port"，如 "127.0.0.1:6379:0"
         * 
         * 使用多态设计，支持通过配置选择存储后端
         */
        Server(int port, const std::string &basedir, StorageType storage_type, const std::string &connection_string,
               const std::string &address = "127.0.0.1")
            : _dispatcher(std::bind(&Server::onUnknownMessage, this, std::placeholders::_1,
                                    std::placeholders::_2, std::placeholders::_3)),
              _codec(std::make_shared<ProtobufCodec>(std::bind(&ProtobufDispatcher::onProtobufMessage, &_dispatcher,
                                                                std::placeholders::_1, std::placeholders::_2, std::placeholders::_3))),
              _consumer_manager(std::make_shared<ConsumerManager>()),
              _connection_manager(std::make_shared<ConnectionManager>()),
              _server(&_baseloop, muduo::net::InetAddress(address, port), "Server")
        {
            // 创建虚拟主机（使用多态存储接口）
            // VirtualHost 会内部创建存储后端，所以直接传递类型和连接字符串
            _virtual_host = std::make_shared<VirtualHost>(HOSTNAME, basedir, storage_type, connection_string);
        
            // 初始化
            init();
        }

        /**
         * @brief 构造函数（向后兼容，使用 SQLite）
         * @param port 服务器监听端口
         * @param basedir 基础目录（用于消息存储）
         * 
         * 为了保持向后兼容性，保留原有接口
         */
        Server(int port, const std::string &basedir, const std::string &address = "127.0.0.1")
            : _dispatcher(std::bind(&Server::onUnknownMessage, this, std::placeholders::_1,
                                    std::placeholders::_2, std::placeholders::_3)),
              _codec(std::make_shared<ProtobufCodec>(std::bind(&ProtobufDispatcher::onProtobufMessage, &_dispatcher,
                                                                std::placeholders::_1, std::placeholders::_2, std::placeholders::_3))),
              _virtual_host(std::make_shared<VirtualHost>(HOSTNAME, basedir, basedir + DBFILE)),
              _consumer_manager(std::make_shared<ConsumerManager>()),
              _connection_manager(std::make_shared<ConnectionManager>()),
              _server(&_baseloop, muduo::net::InetAddress(address, port), "Server")
        {
            init();
        }
        
        ~Server() { _virtual_host->stopDisk(); }

        /**
         * @brief 初始化服务器
         * 注册请求处理函数和设置回调
         */
        void init()
        {
            // 针对历史消息中的所有队列，初始化队列的消费者管理结构
            QueueMap qm = _virtual_host->allQueues();
            for (auto &q : qm)
            {
                _consumer_manager->InitQueueConsumer(q.first);
            }
            // 注册业务请求处理函数
            _dispatcher.registerMessageCallback<MQ::openChannelRequest>(std::bind(&Server::onOpenChannel, this,
                                                                                  std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::closeChannelRequest>(std::bind(&Server::onCloseChannel, this,
                                                                                   std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::declareExchangeRequest>(std::bind(&Server::onDeclareExchange, this,
                                                                                      std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::deleteExchangeRequest>(std::bind(&Server::onDeleteExchange, this,
                                                                                     std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::declareQueueRequest>(std::bind(&Server::onDeclareQueue, this,
                                                                                   std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::deleteQueueRequest>(std::bind(&Server::onDeleteQueue, this,
                                                                                  std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::queueBindRequest>(std::bind(&Server::onQueueBind, this,
                                                                                std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::queueUnBindRequest>(std::bind(&Server::onQueueUnBind, this,
                                                                                  std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::basicPublishRequest>(std::bind(&Server::onBasicPublish, this,
                                                                                   std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::basicAckRequest>(std::bind(&Server::onBasicAck, this,
                                                                               std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::basicConsumeRequest>(std::bind(&Server::onBasicConsume, this,
                                                                                   std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _dispatcher.registerMessageCallback<MQ::basicCancelRequest>(std::bind(&Server::onBasicCancel, this,
                                                                                  std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));

            _dispatcher.registerMessageCallback<MQ::queueStatsRequest>(
                [this](const muduo::net::TcpConnectionPtr &conn, const std::shared_ptr<queueStatsRequest> &msg,
                       muduo::Timestamp) {
                    auto connection = _connection_manager->getConnection(conn);
                    if (connection)
                        if (auto channel = connection->getChannel(msg->cid()))
                            channel->queueStats(msg);
                });

            _dispatcher.registerMessageCallback<MQ::basicRejectRequest>(
                [this](const muduo::net::TcpConnectionPtr &conn, const std::shared_ptr<basicRejectRequest> &msg,
                       muduo::Timestamp) {
                    auto connection = _connection_manager->getConnection(conn);
                    if (connection)
                        if (auto channel = connection->getChannel(msg->cid()))
                            channel->basicReject(msg);
                });

            auto loop = &_baseloop;
            _baseloop.runEvery(0.05, [loop, host = _virtual_host, consumers = _consumer_manager] {
                host->tick(loop, [&](const std::string &name, bool dead) {
                    if (!consumers->empty(name, dead))
                        Channel::schedule(loop, host, consumers, name, dead);
                });
            });
            _server.setMessageCallback(std::bind(&ProtobufCodec::onMessage, _codec.get(),
                                                 std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _server.setConnectionCallback(std::bind(&Server::onConnection, this, std::placeholders::_1));
        }
        void start()
        {
            _server.start();
            _baseloop.loop();
        }

    private:
        // 打开信道
        void onOpenChannel(const muduo::net::TcpConnectionPtr &conn, const openChannelRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("打开信道时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            return mconn->openChannel(message);
        }
        // 关闭信道
        void onCloseChannel(const muduo::net::TcpConnectionPtr &conn, const closeChannelRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("关闭信道时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            return mconn->closeChannel(message);
        }
        // 声明交换机
        void onDeclareExchange(const muduo::net::TcpConnectionPtr &conn, const declareExchangeRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("声明交换机时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("声明交换机时，没有找到信道！");
                return;
            }
            return cp->declareExchange(message);
        }
        // 删除交换机
        void onDeleteExchange(const muduo::net::TcpConnectionPtr &conn, const deleteExchangeRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("删除交换机时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("删除交换机时，没有找到信道！");
                return;
            }
            return cp->deleteExchange(message);
        }
        // 声明队列
        void onDeclareQueue(const muduo::net::TcpConnectionPtr &conn, const declareQueueRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("声明队列时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("声明队列时，没有找到信道！");
                return;
            }
            return cp->declareQueue(message);
        }
        // 删除队列
        void onDeleteQueue(const muduo::net::TcpConnectionPtr &conn, const deleteQueueRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("删除队列时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("删除队列时，没有找到信道！");
                return;
            }
            return cp->deleteQueue(message);
        }
        // 队列绑定
        void onQueueBind(const muduo::net::TcpConnectionPtr &conn, const queueBindRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("队列绑定时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("队列绑定时，没有找到信道！");
                return;
            }
            return cp->queueBind(message);
        }
        // 队列解绑
        void onQueueUnBind(const muduo::net::TcpConnectionPtr &conn, const queueUnBindRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("队列解除绑定时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("队列解除绑定时，没有找到信道！");
                return;
            }
            return cp->queueUnBind(message);
        }
        // 消息发布
        void onBasicPublish(const muduo::net::TcpConnectionPtr &conn, const basicPublishRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("发布消息时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("发布消息时，没有找到信道！");
                return;
            }
            return cp->basicPublish(message);
        }
        // 消息确认
        void onBasicAck(const muduo::net::TcpConnectionPtr &conn, const basicAckRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("确认消息时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("确认消息时，没有找到信道！");
                return;
            }
            return cp->basicAck(message);
        }
        // 队列消息订阅
        void onBasicConsume(const muduo::net::TcpConnectionPtr &conn, const basicConsumeRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("队列消息订阅时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("队列消息订阅时，没有找到信道！");
                return;
            }
            return cp->basicConsume(message);
        }
        // 队列消息取消订阅
        void onBasicCancel(const muduo::net::TcpConnectionPtr &conn, const basicCancelRequestPtr &message, muduo::Timestamp)
        {
            Connection::ptr mconn = _connection_manager->getConnection(conn);
            if (mconn.get() == nullptr)
            {
                DLOG("队列消息取消订阅时，没有找到连接对应的Connection对象！");
                conn->shutdown();
                return;
            }
            Channel::ptr cp = mconn->getChannel(message->cid());
            if (cp.get() == nullptr)
            {
                DLOG("队列消息取消订阅时，没有找到信道！");
                return;
            }
            return cp->basicCancel(message);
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
                conn->setTcpNoDelay(true);
                _connection_manager->newConnection(_virtual_host, _consumer_manager, _codec, conn);
            }
            else
            {
                _connection_manager->delConnection(conn);
            }
        }

    private:
        muduo::net::EventLoop _baseloop;
        ProtobufDispatcher _dispatcher; // 请求分发器对象--要向其中注册请求处理函数
        ProtobufCodecPtr _codec;        // protobuf协议处理器--针对收到的请求数据进行protobuf协议处理
        VirtualHost::ptr _virtual_host;
        ConsumerManager::ptr _consumer_manager;
        ConnectionManager::ptr _connection_manager;
        muduo::net::TcpServer _server;
    };
}
#endif
