#ifndef __M_HOST_H__
#define __M_HOST_H__
#include "mq_exchange.hpp"
#include "mq_queue.hpp"
#include "mq_message.hpp"
#include "mq_binding.hpp"

namespace MQ
{
    class VirtualHost
    {
    public:
        using ptr = std::shared_ptr<VirtualHost>;
        
        /**
         * @brief 构造函数（使用多态存储接口）
         * @param hname 虚拟主机名称
         * @param basedir 消息存储基础目录
         * @param storage_type 存储类型（SQLITE 或 REDIS）
         * @param connection_string 连接字符串
         *   - SQLite: 数据库文件路径，如 "./data/mq.db"
         *   - Redis: "host:port:db_index" 或 "host:port"，如 "127.0.0.1:6379:0"
         * 
         * 使用多态设计，支持通过配置选择存储后端
         */
        VirtualHost(const std::string &hname, const std::string &basedir, 
                   StorageType storage_type, const std::string &connection_string)
            : _host_name(hname),
              _mmp(std::make_shared<MessageManager>(basedir))
        {
            // 创建存储后端
            IStorageBackend::ptr storage = StorageFactory::create(storage_type, connection_string);
            if (storage == nullptr)
            {
                ELOG("创建存储后端失败，类型: %d, 连接: %s", (int)storage_type, connection_string.c_str());
                abort();
            }

            // 使用存储后端创建 Mapper
            _emp = std::make_shared<ExchangeManager>(storage);
            _mqmp = std::make_shared<MsgQueueManager>(storage);
            _bmp = std::make_shared<BindingManager>(storage);

            // 获取到所有队列信息，通过队列名称恢复历史消息数据
            QueueMap qm = _mqmp->allQueues();
            for (const auto &q : qm)
            {
                QueueLimits limits;
                if (!QueueLimits::parse(q.second->args, limits))
                {
                    ELOG("队列 %s 的限额配置无效，使用默认值", q.first.c_str());
                    limits = QueueLimits{};
                }
                _mmp->initQueueMessage(q.first, limits);
            }
        }

        /**
         * @brief 构造函数（向后兼容，使用 SQLite）
         * @param hname 虚拟主机名称
         * @param basedir 消息存储基础目录
         * @param dbfile 数据库文件路径
         * 
         * 为了保持向后兼容性，保留原有接口
         * 内部使用 SQLite 存储后端
         */
        VirtualHost(const std::string &hname, const std::string &basedir, const std::string &dbfile)
            : _host_name(hname),
              _emp(std::make_shared<ExchangeManager>(dbfile)),
              _mqmp(std::make_shared<MsgQueueManager>(dbfile)),
              _bmp(std::make_shared<BindingManager>(dbfile)),
              _mmp(std::make_shared<MessageManager>(basedir))
        {
            // 获取到所有队列信息，通过队列名称恢复历史消息数据
            QueueMap qm = _mqmp->allQueues();
            for (const auto &q : qm)
            {
                QueueLimits limits;
                if (!QueueLimits::parse(q.second->args, limits))
                {
                    ELOG("队列 %s 的限额配置无效，使用默认值", q.first.c_str());
                    limits = QueueLimits{};
                }
                _mmp->initQueueMessage(q.first, limits);
            }
        }

        bool declareExchange(
            const std::string &name,
            ExchangeType type,
            bool durable,
            bool auto_delete,
            const google::protobuf::Map<std::string, std::string> &args)
        {
            return _emp->declareExchange(name, type, durable, auto_delete, args);
        }

        void deleteExchange(const std::string &name)
        {
            // 1.首先删除交换机绑定信息
            _bmp->removeExchangeBindings(name);
            // 2.删除交换机对象
            return _emp->deleteExchange(name);
        }

        bool existsExchange(const std::string &name)
        {
            return _emp->exists(name);
        }

        Exchange::ptr selectExchange(const std::string &ename)
        {
            return _emp->selectExchange(ename);
        }

        bool declareQueue(
            const std::string &qname,
            bool qdurable,
            bool qexclusive,
            bool qauto_delete,
            const google::protobuf::Map<std::string, std::string> &qargs)
        {
            QueueLimits limits;
            if (!QueueLimits::parse(qargs, limits) ||
                !_mqmp->declareQueue(qname, qdurable, qexclusive, qauto_delete, qargs))
                return false;
            _mmp->initQueueMessage(qname, limits);
            return true;
        }

        ResultCode deleteQueue(const std::string &qname)
        {
            if (!_mqmp->exists(qname))
                return RESULT_NOT_FOUND;
            if (!_mmp->destroyQueueMessage(qname))
                return RESULT_STORAGE_BUSY;
            _bmp->removeMsgQueueBindings(qname);
            _mqmp->deleteQueue(qname);
            return RESULT_OK;
        }

        bool existsQueue(const std::string &qname)
        {
            return _mqmp->exists(qname);
        }

        QueueMap allQueues()
        {
            return _mqmp->allQueues();
        }

        bool bind(const std::string &ename, const std::string &qname, const std::string &key)
        {
            Exchange::ptr ep = _emp->selectExchange(ename);
            if (ep.get() == nullptr)
            {
                DLOG("交换机 %s 不存在，无法进行绑定!", ename.c_str());
                return false;
            }

            MsgQueue::ptr mqp = _mqmp->selectQueue(qname);
            if (mqp.get() == nullptr)
            {
                DLOG("队列 %s 不存在，无法进行绑定!", qname.c_str());
                return false;
            }

            // 两个都是持久化才进行持久化
            return _bmp->bind(ename, qname, key, ep->durable && mqp->durable);
        }

        void unBind(const std::string &ename, const std::string &qname)
        {
            return _bmp->unBind(ename, qname);
        }

        MsgQueueBindingMap exchangeBindings(const std::string &ename)
        {
            return _bmp->getExchangeBindings(ename);
        }

        bool existsBinding(const std::string &ename, const std::string &qname)
        {
            return _bmp->exists(ename, qname);
        }

        void publish(muduo::net::EventLoop *loop, const std::string &qname,
                     const BasicProperties *bp, const std::string &body, ResultCallback done)
        {
            auto meta = _mqmp->selectQueue(qname);
            auto queue = _mmp->find(qname);
            if (!meta || !queue)
                return done(RESULT_NOT_FOUND);
            queue->publish(loop, bp, body, meta->durable, std::move(done));
        }

        QueueMessage::ptr queue(const std::string &name) const { return _mmp->find(name); }
        void stopDisk() { _mmp->stopDisk(); }

        template <class Callback>
        void tick(muduo::net::EventLoop *loop, Callback cb) { _mmp->tick(loop, std::move(cb)); }

        void clear()
        {
            _emp->clear();
            _mqmp->clear();
            _bmp->clear();
            _mmp->clear();
        }

    private:
        std::string _host_name;
        ExchangeManager::ptr _emp;
        MsgQueueManager::ptr _mqmp;
        BindingManager::ptr _bmp;
        MessageManager::ptr _mmp;
    };
}
#endif