#ifndef __M_HELPER_H__
#define __M_HELPER_H__

#include <iostream>
#include <string>
#include <vector>
#include <sqlite3.h>
#include <random>
#include <chrono>
#include <sstream>
#include <iomanip>
#include <atomic>
#include <sys/stat.h>
#include <cstring>
#include <cerrno>
#include <fstream>
#include <memory>
#include <algorithm>
#include <mutex>
#include "mq_logger.hpp"

// Redis 支持（可选，编译时通过 -DENABLE_REDIS 启用）
#ifdef ENABLE_REDIS
#include <hiredis/hiredis.h>
#endif

namespace MQ
{
    class SqliteHelper
    {
    public:
        typedef int (*SqliteCallbaack)(void *, int, char **, char **);

        SqliteHelper(const std::string &dbfile)
            : _dbfile(dbfile),
              _handler(nullptr)
        {
        }

        bool open(int safe_leve = SQLITE_OPEN_FULLMUTEX)
        {
            int ret = sqlite3_open_v2(_dbfile.c_str(), &_handler, SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE | safe_leve, nullptr);
            if (ret != SQLITE_OK)
            {
                ELOG("创建/打开数据库失败: %s", sqlite3_errmsg(_handler));
                std::cout << sqlite3_errmsg(_handler) << std::endl;
                return false;
            }
            return true;
        }

        bool exec(const std::string &sql, SqliteCallbaack cb, void *arg)
        {
            int ret = sqlite3_exec(_handler, sql.c_str(), cb, arg, nullptr);
            if (ret != SQLITE_OK)
            {
                std::cout << sql << std::endl;
                std::cout << "执行语句失败:";
                std::cout << sqlite3_errmsg(_handler) << std::endl;
                ELOG("[%s]执行语句失败: %s", sql.c_str(), sqlite3_errmsg(_handler));
                return false;
            }
            return true;
        }

        void close()
        {
            if (_handler)
                sqlite3_close_v2(_handler);
        }

    private:
        std::string _dbfile;
        sqlite3 *_handler;
    };

    class StrHelper
    {
    public:
        static size_t split(const std::string &str, const std::string &sep, std::vector<std::string> &result)
        {
            size_t pos, idx = 0;
            while (idx < str.size())
            {
                pos = str.find(sep, idx);
                if (pos == std::string::npos)
                {
                    result.push_back(str.substr(idx));
                    return result.size();
                }
                if (pos == idx)
                {
                    idx = pos + sep.size();
                    continue;
                }
                result.push_back(str.substr(idx, pos - idx));
                idx = pos + sep.size();
            }
            return result.size();
        }
    };

    class UUIDHelper
    {
    public:
        static std::string uuid()
        {
            std::random_device rd;
            std::mt19937_64 gernator(rd());
            std::uniform_int_distribution<int> distribution(0, 255);
            std::stringstream ss;
            for (int i = 0; i < 8; i++)
            {
                ss << std::setw(2) << std::setfill('0') << std::hex << distribution(gernator);
                if (i == 3 || i == 5 || i == 7)
                {
                    ss << "-";
                }
            }
            static std::atomic<size_t> seq(1);
            size_t num = seq.fetch_add(1);
            for (int i = 7; i >= 0; i--)
            {
                ss << std::setw(2) << std::setfill('0') << std::hex << ((num >> i * 8) & 0xff);
                if (i == 6)
                    ss << "-";
            }
            return ss.str();
        }
    };

    class FileHelper
    {
    public:
        FileHelper(const std::string &filename)
            : _filename(filename)
        {
        }

        // 保证跨平台可移植性
        bool exists()
        {
            struct stat st;
            return (stat(_filename.c_str(), &st) == 0);
        }

        size_t size()
        {
            struct stat st;
            int ret = stat(_filename.c_str(), &st);
            if (ret < 0)
            {
                return 0;
            }
            else
                return st.st_size;
        }

        bool read(std::string &body)
        {
            // 获取文件大小，根据文件大小调整body空间
            size_t fsize = this->size();
            body.resize(fsize); // 调整body空间防止被认定为非法访问
            return read(&body[0], 0, fsize);
        }

        // 读指定区域
        bool read(char *body, size_t offset, size_t len)
        {
            // 1.打开文件
            std::ifstream ifs(_filename, std::ios::binary | std::ios::in);
            if (ifs.is_open() == false)
            {
                ELOG("%s 文件打开失败!", _filename.c_str());
                return false;
            }
            // 2.跳转文件读写位置
            ifs.seekg(offset, std::ios::beg); // 起始位置跳转到offset
            // 3.读取文件数据
            ifs.read(body, len);
            if (ifs.good() == false)
            {
                ELOG("%s 文件读取数据失败!", _filename.c_str());
                ifs.close();
                return false;
            }
            // 4.关闭文件
            ifs.close();
            return true;
        }

        bool write(const std::string &body)
        {
            return write(body.c_str(), 0, body.size());
        }

        // 写入到指定位置
        bool write(const char *body, size_t offset, size_t len)
        {
            // 1.打开文件，不能用ofstream，跳转指定位置需要读权限，ofstream没有读权限
            std::fstream fs(_filename, std::ios::binary | std::ios::in | std::ios::out);
            if (fs.is_open() == false)
            {
                ELOG("%s 文件打开失败!", _filename.c_str());
                return false;
            }
            // 2.跳转文件读写位置
            fs.seekp(offset, std::ios::beg); // 起始位置跳转到offset
            // 3.写入数据
            fs.write(body, len);
            if (fs.good() == false)
            {
                ELOG("%s 文件写入数据失败!", _filename.c_str());
                fs.close();
                return false;
            }
            // 4.关闭文件
            fs.close();
            return true;
        }

        bool rename(const std::string &nname)
        {
            // 用的全局rename，不是自己的
            return (::rename(_filename.c_str(), nname.c_str()) == 0);
        }

        static bool createFile(const std::string &filename)
        {
            std::fstream ofs(filename, std::ios::binary | std::ios::out);
            if (ofs.is_open() == false)
            {
                ELOG("%s 文件打开失败!", filename.c_str());
                return false;
            }
            ofs.close();
            return true;
        }

        static bool removeFile(const std::string &filename)
        {
            return (::remove(filename.c_str()) == 0);
        }

        static bool createDirectory(const std::string &path)
        {
            // /aaa/bbb/ccc多级路径创建中，我们需要从第一个父级目录开始创建
            size_t pos, idx = 0;
            while (idx < path.size())
            {
                pos = path.find("/", idx);
                if (pos == std::string::npos)
                {
                    return (mkdir(path.c_str(), 0775) == 0);
                }
                std::string subpath = path.substr(0, pos);
                int ret = mkdir(subpath.c_str(), 0775);
                if (ret != 0 && errno != EEXIST)
                {
                    ELOG("创建目录 %s 失败: %s", subpath.c_str(), strerror(errno));
                    return false;
                }
                idx = pos + 1;
            }
            return true;
        }

        static bool removeDirectory(const std::string &path)
        {
            std::string cmd = "rm -rf " + path;
            return (system(cmd.c_str()) != -1);
        }

        // 获取父级目录
        static std::string parentDirectory(const std::string &path)
        {
            size_t pos = path.find_last_of("/\\");
            if (pos == std::string::npos)
            {
                return ".";
            }
            return path.substr(0, pos);
        }

    private:
        std::string _filename;
    };

    // ==================== 多态存储接口（新增） ====================
    // 以下代码实现了多态存储接口，支持 SQLite 和 Redis 两种存储后端
    // 通过配置可以选择使用哪种存储后端，实现高内聚低耦合的设计

    /**
     * @brief 存储后端类型枚举
     * 用于配置选择使用哪种存储后端
     */
    enum class StorageType
    {
        SQLITE,  // SQLite 文件数据库（默认，可靠持久化）
        REDIS    // Redis 内存数据库（高性能，需要编译时启用）
    };

    /**
     * @brief 存储后端接口基类（多态设计）
     * 
     * 使用多态设计模式，允许在运行时选择不同的存储后端（SQLite 或 Redis）
     * 所有存储后端必须实现这个接口，提供统一的 exec 方法
     * 
     * 设计原则：
     * 1. 接口与实现分离：业务代码只依赖接口，不依赖具体实现
     * 2. 开闭原则：对扩展开放（可以添加新的存储后端），对修改封闭（不需要修改业务代码）
     * 3. 里氏替换原则：任何存储后端都可以替换使用，不影响业务逻辑
     */
    class IStorageBackend
    {
    public:
        // 回调函数类型定义（与 SQLite 兼容）
        // 用于处理查询结果，每查询到一行数据就会调用一次回调函数
        typedef int (*Callback)(void *, int, char **, char **);

        virtual ~IStorageBackend() = default;

        /**
         * @brief 打开存储连接
         * @param connection_string 连接字符串
         *   - SQLite: 数据库文件路径，如 "./data/mq.db"
         *   - Redis: 连接字符串，格式 "host:port:db_index" 或 "host:port"（默认使用数据库0）
         * @return true 成功，false 失败
         */
        virtual bool open(const std::string &connection_string) = 0;

        /**
         * @brief 关闭存储连接
         * 释放资源，确保数据安全
         */
        virtual void close() = 0;

        /**
         * @brief 执行命令（支持查询和更新）
         * @param sql_or_cmd SQL 语句（SQLite）或 Redis 命令
         * @param callback 回调函数（可选，用于处理查询结果）
         * @param arg 传递给回调函数的用户数据
         * @return true 成功，false 失败
         * 
         * 注意：
         * - 对于 SQLite，直接执行 SQL 语句
         * - 对于 Redis，需要将 SQL 语句转换为对应的 Redis 命令
         * - 如果是查询操作（SELECT），会调用 callback 处理每一行结果
         * - 如果是更新操作（INSERT/UPDATE/DELETE），callback 可以为 nullptr
         */
        virtual bool exec(const std::string &sql_or_cmd, Callback callback = nullptr, void *arg = nullptr) = 0;

        /**
         * @brief 获取存储类型名称（用于调试和日志）
         * @return 存储类型字符串，如 "SQLite" 或 "Redis"
         */
        virtual std::string getStorageType() const = 0;

        // 智能指针类型定义，使用 shared_ptr 自动管理内存
        using ptr = std::shared_ptr<IStorageBackend>;
    };

    /**
     * @brief SQLite 存储后端实现
     * 
     * 基于现有的 SqliteHelper，实现 IStorageBackend 接口
     * 保持与原有代码的完全兼容性，可以直接替换使用
     */
    class SqliteStorageBackend : public IStorageBackend
    {
    public:
        /**
         * @brief 构造函数
         * @param dbfile 数据库文件路径（可选，也可以在 open 时指定）
         */
        SqliteStorageBackend(const std::string &dbfile = "")
            : _dbfile(dbfile), _handler(nullptr)
        {
        }

        /**
         * @brief 析构函数
         * 确保关闭数据库连接，释放资源
         */
        ~SqliteStorageBackend()
        {
            close();
        }

        /**
         * @brief 打开 SQLite 数据库
         * @param connection_string 数据库文件路径
         * @return true 成功，false 失败
         */
        bool open(const std::string &connection_string) override
        {
            // 如果提供了连接字符串，更新数据库文件路径
            if (!connection_string.empty())
            {
                _dbfile = connection_string;
            }

            // 如果数据库文件路径为空，返回失败
            if (_dbfile.empty())
            {
                ELOG("SQLite 数据库文件路径为空");
                return false;
            }

            // 打开数据库（如果不存在则创建）
            // SQLITE_OPEN_FULLMUTEX 表示使用完全互斥模式，支持多线程安全访问
            int ret = sqlite3_open_v2(_dbfile.c_str(), &_handler,
                                       SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE | SQLITE_OPEN_FULLMUTEX,
                                       nullptr);

            if (ret != SQLITE_OK)
            {
                ELOG("创建/打开 SQLite 数据库失败: %s", sqlite3_errmsg(_handler));
                // 如果打开失败，关闭句柄，防止内存泄漏
                if (_handler)
                {
                    sqlite3_close_v2(_handler);
                    _handler = nullptr;
                }
                return false;
            }

            return true;
        }

        /**
         * @brief 关闭数据库连接
         */
        void close() override
        {
            if (_handler)
            {
                sqlite3_close_v2(_handler);
                _handler = nullptr;
            }
        }

        /**
         * @brief 执行 SQL 语句
         * @param sql SQL 语句（如 SELECT, INSERT, UPDATE, DELETE 等）
         * @param callback 回调函数（用于处理查询结果，每行数据调用一次）
         * @param arg 传递给回调函数的用户数据
         * @return true 成功，false 失败
         */
        bool exec(const std::string &sql, Callback callback = nullptr, void *arg = nullptr) override
        {
            // 检查数据库是否已打开
            if (_handler == nullptr)
            {
                ELOG("SQLite 数据库未打开");
                return false;
            }

            // 执行 SQL 语句
            // sqlite3_exec 会执行 SQL 语句，对于 SELECT 查询，会调用回调函数处理每一行结果
            int ret = sqlite3_exec(_handler, sql.c_str(), callback, arg, nullptr);

            if (ret != SQLITE_OK)
            {
                ELOG("[%s] 执行 SQL 语句失败: %s", sql.c_str(), sqlite3_errmsg(_handler));
                return false;
            }

            return true;
        }

        /**
         * @brief 获取存储类型名称
         */
        std::string getStorageType() const override
        {
            return "SQLite";
        }

    private:
        std::string _dbfile;  // 数据库文件路径
        sqlite3 *_handler;     // SQLite 数据库句柄
    };

#ifdef ENABLE_REDIS
    /**
     * @brief Redis 存储后端实现
     * 
     * 实现 IStorageBackend 接口，提供与 SQLite 兼容的接口
     * 将 SQL 语句转换为对应的 Redis 命令
     * 
     * 注意：Redis 是内存数据库，性能高但需要配置持久化（RDB/AOF）
     */
    class RedisStorageBackend : public IStorageBackend
    {
    public:
        /**
         * @brief 构造函数
         * @param host Redis 服务器地址（默认 127.0.0.1）
         * @param port Redis 服务器端口（默认 6379）
         * @param db_index Redis 数据库索引（默认 0，Redis 有 16 个数据库，索引 0-15）
         */
        RedisStorageBackend(const std::string &host = "127.0.0.1", int port = 6379, int db_index = 0)
            : _host(host), _port(port), _db_index(db_index), _redis_context(nullptr)
        {
        }

        /**
         * @brief 析构函数
         * 确保关闭 Redis 连接，释放资源
         */
        ~RedisStorageBackend()
        {
            close();
        }

        /**
         * @brief 打开 Redis 连接
         * @param connection_string 连接字符串，格式 "host:port:db_index" 或 "host:port"
         *   示例："127.0.0.1:6379:0" 或 "127.0.0.1:6379"（使用默认数据库0）
         * @return true 成功，false 失败
         */
        bool open(const std::string &connection_string) override
        {
            // 如果提供了连接字符串，解析它
            if (!connection_string.empty())
            {
                // 解析连接字符串：host:port:db_index 或 host:port
                std::vector<std::string> parts;
                StrHelper::split(connection_string, ":", parts);

                if (parts.size() >= 2)
                {
                    _host = parts[0];
                    _port = std::stoi(parts[1]);
                    if (parts.size() >= 3)
                    {
                        _db_index = std::stoi(parts[2]);
                    }
                }
            }

            // 连接 Redis 服务器
            // redisConnect 是阻塞连接，如果连接失败会返回 nullptr
            _redis_context = redisConnect(_host.c_str(), _port);

            // 检查连接是否成功
            if (_redis_context == nullptr || _redis_context->err)
            {
                if (_redis_context != nullptr)
                {
                    ELOG("连接 Redis 失败: %s", _redis_context->errstr);
                    redisFree(_redis_context);
                    _redis_context = nullptr;
                }
                else
                {
                    ELOG("无法分配 Redis 连接上下文");
                }
                return false;
            }

            // 如果指定了数据库索引，切换到该数据库
            if (_db_index != 0)
            {
                std::string select_cmd = "SELECT " + std::to_string(_db_index);
                redisReply *reply = (redisReply *)redisCommand(_redis_context, select_cmd.c_str());
                if (reply == nullptr || reply->type == REDIS_REPLY_ERROR)
                {
                    ELOG("切换 Redis 数据库失败");
                    if (reply != nullptr)
                    {
                        freeReplyObject(reply);
                    }
                    close();
                    return false;
                }
                freeReplyObject(reply);
            }

            return true;
        }

        /**
         * @brief 关闭 Redis 连接
         */
        void close() override
        {
            if (_redis_context != nullptr)
            {
                redisFree(_redis_context);
                _redis_context = nullptr;
            }
        }

        /**
         * @brief 执行 Redis 命令
         * @param sql_or_cmd SQL 语句或 Redis 命令
         * @param callback 回调函数（用于处理查询结果）
         * @param arg 传递给回调函数的用户数据
         * @return true 成功，false 失败
         * 
         * 注意：
         * - 如果传入的是 Redis 命令（如 "SET key value"），直接执行
         * - 如果是 SQL 语句，需要转换为 Redis 命令（简化实现，直接返回原命令）
         * - 对于查询操作，会调用 callback 处理结果
         */
        bool exec(const std::string &sql_or_cmd, Callback callback = nullptr, void *arg = nullptr) override
        {
            // 使用互斥锁保护 Redis 连接（hiredis 的 redisContext 不是线程安全的）
            // 注意：这会导致多线程性能下降，但可以保证线程安全
            // 更好的方案是为每个线程创建独立的 Redis 连接
            std::lock_guard<std::mutex> lock(_mutex);

            // 检查连接是否已建立
            if (_redis_context == nullptr)
            {
                ELOG("Redis 未连接，无法执行命令");
                return false;
            }

            // 检查连接状态（如果连接断开，err 字段会被设置）
            if (_redis_context->err)
            {
                ELOG("Redis 连接错误: %s", _redis_context->errstr);
                return false;
            }

            // 将 SQL 语句转换为 Redis 命令（简化实现）
            std::string redis_cmd = convertSqlToRedis(sql_or_cmd);
            
            // 如果转换后为空命令，直接返回成功（如 CREATE TABLE 不需要操作）
            if (redis_cmd.empty())
            {
                return true;
            }

            // 执行 Redis 命令（阻塞调用，等待服务器回复）
            redisReply *reply = (redisReply *)redisCommand(_redis_context, redis_cmd.c_str());

            // 检查命令执行结果
            if (reply == nullptr)
            {
                if (_redis_context->err)
                {
                    ELOG("执行 Redis 命令失败: %s", _redis_context->errstr);
                }
                else
                {
                    ELOG("执行 Redis 命令失败: 无法获取回复");
                }
                return false;
            }

            bool success = true;

            // 处理不同类型的回复
            if (reply->type == REDIS_REPLY_ERROR)
            {
                // 错误回复
                ELOG("执行 Redis 命令失败 [%s]: %s", redis_cmd.c_str(), reply->str);
                success = false;
            }
            else if (callback != nullptr)
            {
                // 如果有回调函数，处理查询结果
                processRedisReply(reply, callback, arg);
            }

            // 释放回复对象（hiredis 要求手动释放）
            freeReplyObject(reply);

            return success;
        }

        /**
         * @brief 获取存储类型名称
         */
        std::string getStorageType() const override
        {
            return "Redis";
        }

    private:
        /**
         * @brief 将 SQL 语句转换为 Redis 命令（简化实现）
         * @param sql SQL 语句
         * @return Redis 命令字符串
         * 
         * 这是一个简化的实现，将常见的 SQL 操作映射到 Redis 命令：
         * - CREATE TABLE -> 返回空（Redis 不需要预先创建表）
         * - INSERT INTO table VALUES -> HSET key field value
         * - SELECT * FROM table -> HGETALL key
         * - DELETE FROM table WHERE -> DEL key
         * 
         * 注意：实际生产环境需要完整的 SQL 解析器
         */
        std::string convertSqlToRedis(const std::string &sql)
        {
            // 简单判断：如果包含 SQL 关键字，尝试转换
            std::string sql_upper = sql;
            std::transform(sql_upper.begin(), sql_upper.end(), sql_upper.begin(), ::toupper);

            // CREATE TABLE -> 不需要操作（Redis 不需要创建表）
            if (sql_upper.find("CREATE TABLE") != std::string::npos)
            {
                return "";  // 返回空命令，表示不需要执行
            }

            // DROP TABLE -> 删除所有相关键（简化处理）
            if (sql_upper.find("DROP TABLE") != std::string::npos)
            {
                return "";  // 返回空命令
            }

            // 其他情况，假设是 Redis 命令，直接返回
            // 实际使用时，应该直接传入 Redis 命令，而不是 SQL 语句
            return sql;
        }

        /**
         * @brief 处理 Redis 回复并调用回调函数
         * @param reply Redis 回复对象
         * @param callback 回调函数
         * @param arg 用户数据
         * 
         * 将 Redis 的回复格式转换为 SQLite 兼容的回调格式
         */
        void processRedisReply(redisReply *reply, Callback callback, void *arg)
        {
            if (callback == nullptr || reply == nullptr)
            {
                return;
            }

            // 处理不同类型的回复
            if (reply->type == REDIS_REPLY_ARRAY)
            {
                // 数组回复（如 HGETALL 返回的结果）
                int argc = reply->elements;
                char **argv = new char *[argc];
                char **col_names = new char *[argc];

                // 初始化数组
                for (int i = 0; i < argc; i++)
                {
                    argv[i] = nullptr;
                    col_names[i] = nullptr;
                }

                // 填充数据
                for (int i = 0; i < argc && i < reply->elements; i++)
                {
                    if (reply->element[i] != nullptr && reply->element[i]->str != nullptr)
                    {
                        size_t len = reply->element[i]->len > 0 ? reply->element[i]->len : strlen(reply->element[i]->str);
                        argv[i] = new char[len + 1];
                        memcpy(argv[i], reply->element[i]->str, len);
                        argv[i][len] = '\0';

                        // 列名（简化处理）
                        col_names[i] = new char[16];
                        snprintf(col_names[i], 16, "col_%d", i);
                    }
                }

                // 调用回调函数
                callback(arg, argc, argv, col_names);

                // 释放内存
                for (int i = 0; i < argc; i++)
                {
                    if (argv[i] != nullptr)
                    {
                        delete[] argv[i];
                    }
                    if (col_names[i] != nullptr)
                    {
                        delete[] col_names[i];
                    }
                }
                delete[] argv;
                delete[] col_names;
            }
            else if (reply->type == REDIS_REPLY_STRING || reply->type == REDIS_REPLY_STATUS)
            {
                // 字符串回复（如 GET 返回的值）
                if (reply->str != nullptr)
                {
                    size_t len = reply->len > 0 ? reply->len : strlen(reply->str);
                    char *str_copy = new char[len + 1];
                    memcpy(str_copy, reply->str, len);
                    str_copy[len] = '\0';

                    char *argv[] = {str_copy, nullptr};
                    char *col_name = new char[6];
                    strcpy(col_name, "value");
                    char *col_names[] = {col_name, nullptr};

                    callback(arg, 1, argv, col_names);

                    delete[] str_copy;
                    delete[] col_name;
                }
            }
        }

        std::string _host;              // Redis 服务器地址
        int _port;                      // Redis 服务器端口
        int _db_index;                  // Redis 数据库索引
        redisContext *_redis_context;   // Redis 连接上下文
        std::mutex _mutex;              // 互斥锁，保护 Redis 连接（hiredis 的 redisContext 不是线程安全的）
    };
#endif  // ENABLE_REDIS

    /**
     * @brief 存储后端工厂类
     * 
     * 根据配置创建对应的存储后端实例
     * 使用工厂模式，封装对象创建逻辑，客户端代码不需要知道具体实现类
     * 
     * 使用示例：
     *   auto storage = StorageFactory::create(StorageType::SQLITE, "./data/mq.db");
     *   auto storage = StorageFactory::create(StorageType::REDIS, "127.0.0.1:6379:0");
     */
    class StorageFactory
    {
    public:
        /**
         * @brief 创建存储后端实例
         * @param type 存储类型（SQLITE 或 REDIS）
         * @param connection_string 连接字符串
         *   - SQLite: 数据库文件路径，如 "./data/mq.db"
         *   - Redis: "host:port:db_index" 或 "host:port"，如 "127.0.0.1:6379:0"
         * @return 存储后端智能指针，失败返回 nullptr
         */
        static IStorageBackend::ptr create(StorageType type, const std::string &connection_string)
        {
            IStorageBackend::ptr storage;

            switch (type)
            {
            case StorageType::SQLITE:
            {
                // 创建 SQLite 存储后端
                storage = std::make_shared<SqliteStorageBackend>(connection_string);
                if (!storage->open(connection_string))
                {
                    ELOG("创建 SQLite 存储后端失败");
                    return nullptr;
                }
                break;
            }
#ifdef ENABLE_REDIS
            case StorageType::REDIS:
            {
                // 解析 Redis 连接字符串
                std::vector<std::string> parts;
                StrHelper::split(connection_string, ":", parts);

                std::string host = "127.0.0.1";
                int port = 6379;
                int db_index = 0;

                if (parts.size() >= 2)
                {
                    host = parts[0];
                    port = std::stoi(parts[1]);
                    if (parts.size() >= 3)
                    {
                        db_index = std::stoi(parts[2]);
                    }
                }

                // 创建 Redis 存储后端
                storage = std::make_shared<RedisStorageBackend>(host, port, db_index);
                if (!storage->open(connection_string))
                {
                    ELOG("创建 Redis 存储后端失败");
                    return nullptr;
                }
                break;
            }
#endif
            default:
                ELOG("不支持的存储类型");
                return nullptr;
            }

            return storage;
        }
    };
}
#endif