#ifndef __M_QUEUE_H__
#define __M_QUEUE_H__
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>

namespace MQ
{
    struct MsgQueue
    {
        using ptr = std::shared_ptr<MsgQueue>;
        std::string name;
        bool durable;
        bool exclusive;
        bool auto_delete;
        google::protobuf::Map<std::string, std::string> args;
        MsgQueue() {}
        MsgQueue(const std::string &qname,
                 bool qdurable,
                 bool qexclusive,
                 bool qauto_delete,
                 const google::protobuf::Map<std::string, std::string> qargs)
            : name(qname), durable(qdurable), exclusive(qexclusive), auto_delete(qauto_delete), args(qargs)
        {
        }
        void setArgs(const std::string &str_args) // 解析str_args，将内容存储到成员中
        {
            std::vector<std::string> sub_args;
            StrHelper::split(str_args, "&", sub_args);

            for (auto &str : sub_args)
            {
                size_t pos = str.find("=");
                std::string key = str.substr(0, pos);
                std::string val = str.substr(pos + 1);
                args[key] = val;
            }
        }

        std::string getArgs() // 将args中的内容进行序列化后，返回一个字符串
        {
            std::string result;
            for (auto start = args.begin(); start != args.end(); ++start)
            {
                result += start->first + "=" + start->second + "&";
            }
            return result;
        }
    };

    using QueueMap = std::unordered_map<std::string, MsgQueue::ptr>;
    class MsgQueueMapper
    {
    public:
        /**
         * @brief 构造函数（使用多态存储接口）
         * @param storage 存储后端智能指针（SQLite 或 Redis）
         * 
         * 使用多态设计，支持 SQLite 和 Redis 两种存储后端
         * 通过配置可以选择使用哪种存储后端
         */
        MsgQueueMapper(IStorageBackend::ptr storage)
            : _storage(storage)
        {
            if (_storage == nullptr)
            {
                ELOG("存储后端为空，无法创建 MsgQueueMapper");
                abort();
            }
            createTable();
        }

        /**
         * @brief 构造函数（向后兼容，使用 SQLite）
         * @param dbfile 数据库文件路径
         * 
         * 为了保持向后兼容性，保留原有接口
         * 内部使用 SQLite 存储后端
         */
        MsgQueueMapper(const std::string &dbfile)
        {
            // 创建 SQLite 存储后端
            std::string path = FileHelper::parentDirectory(dbfile);
            FileHelper::createDirectory(path);
            _storage = std::make_shared<SqliteStorageBackend>(dbfile);
            if (!_storage->open(dbfile))
            {
                ELOG("打开 SQLite 数据库失败: %s", dbfile.c_str());
                abort();
            }
            createTable();
        }

        /**
         * @brief 创建表（SQLite）或初始化存储结构（Redis）
         * 
         * 对于 SQLite，创建数据库表
         * 对于 Redis，不需要创建表（Redis 不需要预先定义结构）
         */
        void createTable()
        {
            std::stringstream sql;
            sql << "create table if not exists queue_table(";
            sql << "name varchar(32) primary key, ";
            sql << "durable int, ";
            sql << "exclusive int, ";
            sql << "auto_delete int, ";
            sql << "args varchar(128));";
            // 对于 Redis，CREATE TABLE 会被转换为空命令，直接返回成功
            bool ret = _storage->exec(sql.str(), nullptr, nullptr);
            if (!ret)
            {
                ELOG("创建队列表失败");
                abort();
            }
        }

        /**
         * @brief 删除表（SQLite）或清理存储结构（Redis）
         */
        void removeTable()
        {
            std::string sql = "drop table if exists queue_table;";
            _storage->exec(sql, nullptr, nullptr);
        }

        /**
         * @brief 插入队列信息
         * @param queue 队列对象
         * @return true 成功，false 失败
         */
        bool insert(MsgQueue::ptr &queue)
        {
            std::stringstream sql;
            sql << "insert into queue_table values(";
            sql << "'" << queue->name << "', ";
            sql << queue->durable << ", ";
            sql << queue->exclusive << ", ";
            sql << queue->auto_delete << ", ";
            sql << "'" << queue->getArgs() << "');";
            return _storage->exec(sql.str(), nullptr, nullptr);
        }

        /**
         * @brief 删除队列信息
         * @param name 队列名称
         */
        void remove(const std::string &name)
        {
            std::stringstream sql;
            sql << "delete from queue_table where name=";
            sql << "'" << name << "';";
            _storage->exec(sql.str(), nullptr, nullptr);
        }

        /**
         * @brief 恢复所有队列信息
         * @return 队列映射表
         * 
         * 从存储后端恢复所有持久化的队列信息
         */
        QueueMap recovery()
        {
            QueueMap result;
            std::string sql = "select name, durable,exclusive,auto_delete, args from queue_table;";
            _storage->exec(sql, selectCallback, &result);
            return result;
        }

    private:
        static int selectCallback(void *arg, int numcol, char **row, char **fields)
        {
            QueueMap *result = (QueueMap *)arg;
            auto mqp = std::make_shared<MsgQueue>();
            mqp->name = row[0];
            mqp->durable = (bool)std::stoi(row[1]);
            mqp->exclusive = (bool)std::stoi(row[2]);
            mqp->auto_delete = (bool)std::stoi(row[3]);
            if (row[4])
                mqp->setArgs(row[4]);
            result->insert(std::make_pair(mqp->name, mqp));
            return 0;
        }

    private:
        IStorageBackend::ptr _storage;  // 存储后端（多态接口）
    };

    class MsgQueueManager
    {
    public:
        using ptr = std::shared_ptr<MsgQueueManager>;
        
        /**
         * @brief 构造函数（使用多态存储接口）
         * @param storage 存储后端智能指针（SQLite 或 Redis）
         */
        MsgQueueManager(IStorageBackend::ptr storage)
            : _mapper(storage)
        {
            _msg_queues = _mapper.recovery();
        }

        /**
         * @brief 构造函数（向后兼容，使用 SQLite）
         * @param dbfile 数据库文件路径
         */
        MsgQueueManager(const std::string &dbfile)
            : _mapper(dbfile)
        {
            _msg_queues = _mapper.recovery();
        }

        bool declareQueue(const std::string &qname,
                          bool qdurable,
                          bool qexclusive,
                          bool qauto_delete,
                          const google::protobuf::Map<std::string, std::string> &qargs)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msg_queues.find(qname);
            if (it != _msg_queues.end())
            {
                return true;
            }
            MsgQueue::ptr mqp = std::make_shared<MsgQueue>();
            mqp->name = qname;
            mqp->durable = qdurable;
            mqp->exclusive = qexclusive;
            mqp->auto_delete = qauto_delete;
            mqp->args = qargs;
            if (qdurable)
            {
                bool ret = _mapper.insert(mqp);
                if (!ret)
                {
                    return false;
                }
            }
            _msg_queues.insert(std::make_pair(qname, mqp));
            return true;
        }

        void deleteQueue(const std::string &name)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msg_queues.find(name);
            if (it == _msg_queues.end())
            {
                return;
            }
            if (it->second->durable == true)
                _mapper.remove(name);
            _msg_queues.erase(name);
        }

        MsgQueue::ptr selectQueue(const std::string &name)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msg_queues.find(name);
            if (it == _msg_queues.end())
            {
                return MsgQueue::ptr();
            }
            return it->second;
        }

        QueueMap allQueues()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _msg_queues;
        }

        bool exists(const std::string &name)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msg_queues.find(name);
            if (it == _msg_queues.end())
            {
                return false;
            }
            return true;
        }

        size_t size()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _msg_queues.size();
        }

        void clear()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _mapper.removeTable();
            _msg_queues.clear();
        }

    private:
        std::mutex _mutex;
        MsgQueueMapper _mapper;
        QueueMap _msg_queues;
    };
}
#endif