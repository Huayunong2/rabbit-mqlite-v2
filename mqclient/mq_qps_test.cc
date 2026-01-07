/**
 * @file mq_qps_test.cc
 * @brief 消息队列系统完整QPS压测工具
 * 
 * 该工具测试完整的消息队列系统性能，包括：
 * - 网络通信（TCP连接、协议编解码）
 * - 消息序列化/反序列化（Protobuf）
 * - 路由逻辑（Exchange、Binding）
 * - 队列管理（入队、出队）
 * - 消费者管理（负载均衡）
 * 
 * 测试场景：
 * - 不同并发度（发布线程数、消费线程数）
 * - 不同消息大小
 * - 持久化/非持久化消息
 * - 多次运行取平均值
 */

#include "mq_connection.hpp"
#include "mq_channel.hpp"
#include "../mqcommon/mq_logger.hpp"
#include <iostream>
#include <thread>
#include <vector>
#include <atomic>
#include <chrono>
#include <string>
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <cmath>
#include <mutex>
#include <random>
#include <map>
#include <numeric>

// 测试配置
struct QPSTestConfig
{
    std::string server_host;          // 服务器地址
    int server_port;                   // 服务器端口
    int publish_threads;               // 发布线程数
    int consume_threads;               // 消费线程数
    int messages_per_thread;            // 每线程消息数
    int message_size;                  // 消息大小（字节）
    bool durable;                      // 是否持久化
    int warmup_messages;               // 预热消息数
    int runs;                          // 运行次数
    std::string report_file;           // 报告文件路径
};

// 单次运行结果
struct QPSRunResult
{
    int total_messages;                // 总消息数
    int published_messages;            // 已发布消息数
    int consumed_messages;             // 已消费消息数
    double publish_time;               // 发布总耗时（秒）
    double consume_time;               // 消费总耗时（秒）
    double publish_qps;                // 发布QPS
    double consume_qps;                // 消费QPS
    double end_to_end_time;            // 端到端总耗时（秒）
    double end_to_end_qps;             // 端到端QPS
    std::vector<double> publish_latencies;  // 发布延迟（毫秒）
    std::vector<double> consume_latencies;  // 消费延迟（毫秒）
    std::vector<double> e2e_latencies;      // 端到端延迟（毫秒）
    double avg_publish_latency;        // 平均发布延迟
    double avg_consume_latency;        // 平均消费延迟
    double avg_e2e_latency;            // 平均端到端延迟
    double p99_publish_latency;        // P99发布延迟
    double p99_consume_latency;        // P99消费延迟
    double p99_e2e_latency;            // P99端到端延迟
    int publish_errors;                 // 发布错误数
    int consume_errors;                 // 消费错误数
    double success_rate;               // 成功率
    
    void calculateStats()
    {
        // 计算发布延迟统计
        if (!publish_latencies.empty())
        {
            std::sort(publish_latencies.begin(), publish_latencies.end());
            avg_publish_latency = std::accumulate(publish_latencies.begin(), publish_latencies.end(), 0.0) / publish_latencies.size();
            p99_publish_latency = percentile(publish_latencies, 99.0);
        }
        
        // 计算消费延迟统计
        if (!consume_latencies.empty())
        {
            std::sort(consume_latencies.begin(), consume_latencies.end());
            avg_consume_latency = std::accumulate(consume_latencies.begin(), consume_latencies.end(), 0.0) / consume_latencies.size();
            p99_consume_latency = percentile(consume_latencies, 99.0);
        }
        
        // 计算端到端延迟统计
        if (!e2e_latencies.empty())
        {
            std::sort(e2e_latencies.begin(), e2e_latencies.end());
            avg_e2e_latency = std::accumulate(e2e_latencies.begin(), e2e_latencies.end(), 0.0) / e2e_latencies.size();
            p99_e2e_latency = percentile(e2e_latencies, 99.0);
        }
        
        // 计算成功率
        int total_ops = published_messages + consume_errors;
        if (total_ops > 0)
        {
            success_rate = (double)(published_messages + consumed_messages) / (total_messages * 2) * 100.0;
        }
    }
    
private:
    double percentile(const std::vector<double> &data, double p)
    {
        if (data.empty()) return 0.0;
        double index = (p / 100.0) * (data.size() - 1);
        int lower = static_cast<int>(std::floor(index));
        int upper = static_cast<int>(std::ceil(index));
        if (lower == upper) return data[lower];
        double weight = index - lower;
        return data[lower] * (1 - weight) + data[upper] * weight;
    }
};

// 全局统计（线程安全）
std::mutex stats_mutex;
std::atomic<int> global_published(0);
std::atomic<int> global_consumed(0);
std::atomic<int> global_publish_errors(0);
std::atomic<int> global_consume_errors(0);
std::vector<std::pair<std::chrono::high_resolution_clock::time_point, std::string>> message_timestamps; // (发布时间, 消息ID)
std::map<std::string, std::chrono::high_resolution_clock::time_point> publish_times; // 消息ID -> 发布时间
std::map<std::string, std::chrono::high_resolution_clock::time_point> consume_times; // 消息ID -> 消费时间

/**
 * @brief 生成指定大小的随机字符串
 */
std::string generateMessage(int size)
{
    static const char charset[] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    static std::random_device rd;
    static std::mt19937 gen(rd());
    static std::uniform_int_distribution<> dis(0, sizeof(charset) - 2);
    
    std::string str;
    str.reserve(size);
    for (int i = 0; i < size; ++i)
    {
        str += charset[dis(gen)];
    }
    return str;
}

/**
 * @brief 发布线程函数
 */
void publish_thread(const QPSTestConfig &config, int thread_id, 
                    std::vector<double> &latencies, std::atomic<int> &published_count,
                    MQ::Connection::ptr &conn_ref, MQ::AsyncWorker::ptr &worker_ref)
{
    try
    {
        // 创建AsyncWorker（确保EventLoop线程一直存在）
        MQ::AsyncWorker::ptr awp = std::make_shared<MQ::AsyncWorker>();
        worker_ref = awp;  // 保存worker引用，防止EventLoop线程退出
        
        // 等待一小段时间，确保EventLoop线程启动
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        
        // 创建连接和通道（使用try-catch包装，避免段错误导致程序崩溃）
        MQ::Connection::ptr conn;
        try {
            conn = std::make_shared<MQ::Connection>(config.server_host, config.server_port, awp);
        } catch (const std::exception& e) {
            ELOG("发布线程 %d 创建连接失败: %s", thread_id, e.what());
            global_publish_errors += config.messages_per_thread;
            return;
        } catch (...) {
            ELOG("发布线程 %d 创建连接失败: 未知错误", thread_id);
            global_publish_errors += config.messages_per_thread;
            return;
        }
        
        conn_ref = conn;  // 保存连接引用，防止过早析构
        
        // 等待连接建立完成
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        
        MQ::Channel::ptr channel = conn->openChannel();
        
        if (!channel)
        {
            global_publish_errors += config.messages_per_thread;
            return;
        }
        
        // 声明交换机和队列（所有线程使用同一个队列）
        google::protobuf::Map<std::string, std::string> tmp_map;
        std::string exchange_name = "qps_test_exchange";
        std::string queue_name = "qps_test_queue";
        
        channel->declareExchange(exchange_name, MQ::ExchangeType::DIRECT, config.durable, false, tmp_map);
        channel->declareQueue(queue_name, config.durable, false, false, tmp_map);
        channel->queueBind(exchange_name, queue_name, "qps_test_key");
        
        // 发布消息
        for (int i = 0; i < config.messages_per_thread; ++i)
        {
            auto start_time = std::chrono::high_resolution_clock::now();
            
            MQ::BasicProperties bp;
            std::string msg_id = MQ::UUIDHelper::uuid();
            bp.set_id(msg_id);
            bp.set_delivery_mode(config.durable ? MQ::DeliveryMode::DURABLE : MQ::DeliveryMode::UNDURABLE);
            bp.set_routing_key("qps_test_key");
            
            std::string message_body = generateMessage(config.message_size);
            
            try
            {
                channel->basicPublish(exchange_name, &bp, message_body);
                
                auto end_time = std::chrono::high_resolution_clock::now();
                auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time);
                double latency_ms = duration.count() / 1000.0;
                
                {
                    std::lock_guard<std::mutex> lock(stats_mutex);
                    latencies.push_back(latency_ms);
                    publish_times[msg_id] = start_time;
                }
                
                published_count++;
                global_published++;
            }
            catch (...)
            {
                global_publish_errors++;
            }
        }
        
        // 等待所有消息发送完成
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        
        // 不关闭通道和连接，让它们保持打开直到测试结束
        // 连接会在测试函数结束时统一关闭
    }
    catch (...)
    {
        global_publish_errors += config.messages_per_thread;
    }
}

// 线程安全的统计结构
struct ThreadSafeStats
{
    std::mutex mutex;
    std::vector<double> latencies;
    std::atomic<int> consumed_count{0};
    MQ::Channel::ptr channel;
    
    void addLatency(double latency_ms)
    {
        std::lock_guard<std::mutex> lock(mutex);
        latencies.push_back(latency_ms);
    }
    
    // ackMessage已移到回调中直接处理
};

// 全局统计映射（thread_id -> stats）
std::map<int, std::shared_ptr<ThreadSafeStats>> thread_stats_map;
std::mutex thread_stats_mutex;

/**
 * @brief 创建消费回调函数（匹配ConsumerCallback签名）
 */
MQ::ConsumerCallback make_consume_callback(int thread_id, std::shared_ptr<ThreadSafeStats> stats)
{
    return [thread_id, stats](const std::string &consumer_tag, const MQ::BasicProperties *bp, const std::string &body)
    {
        auto consume_time = std::chrono::high_resolution_clock::now();
        std::string msg_id = bp->id();
        
        // 先更新统计（快速操作）
        {
            std::lock_guard<std::mutex> lock(stats_mutex);
            consume_times[msg_id] = consume_time;
            
            // 计算端到端延迟
            if (publish_times.find(msg_id) != publish_times.end())
            {
                auto e2e_duration = std::chrono::duration_cast<std::chrono::microseconds>(
                    consume_time - publish_times[msg_id]);
                double e2e_latency_ms = e2e_duration.count() / 1000.0;
                stats->addLatency(e2e_latency_ms);
            }
        }
        
        // 确认消息（在EventLoop线程中执行，避免mutex问题）
        // 注意：消费回调在线程池中执行，但basicAck需要在EventLoop线程中执行
        // 这里先更新计数，ACK操作延迟执行
        stats->consumed_count++;
        global_consumed++;
        
        // 异步执行ACK（避免阻塞）
        if (stats->channel) {
            // basicAck会等待响应，可能阻塞，所以需要小心处理
            // 暂时先不ACK，或者使用异步方式
            try {
                stats->channel->basicAck(msg_id);
            } catch (...) {
                // 忽略错误
            }
        }
    };
}

/**
 * @brief 消费线程函数
 */
void consume_thread(const QPSTestConfig &config, int thread_id,
                    std::shared_ptr<ThreadSafeStats> stats,
                    std::atomic<bool> &start_consuming,
                    MQ::Connection::ptr &conn_ref, MQ::AsyncWorker::ptr &worker_ref)
{
    try
    {
        // 创建AsyncWorker（确保EventLoop线程一直存在）
        MQ::AsyncWorker::ptr awp = std::make_shared<MQ::AsyncWorker>();
        worker_ref = awp;  // 保存worker引用，防止EventLoop线程退出
        
        // 等待一小段时间，确保EventLoop线程启动
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        
        // 创建连接和通道（使用try-catch包装，避免段错误导致程序崩溃）
        MQ::Connection::ptr conn;
        try {
            conn = std::make_shared<MQ::Connection>(config.server_host, config.server_port, awp);
        } catch (const std::exception& e) {
            ELOG("线程 %d 创建连接失败: %s", thread_id, e.what());
            global_consume_errors++;
            return;
        } catch (...) {
            ELOG("线程 %d 创建连接失败: 未知错误", thread_id);
            global_consume_errors++;
            return;
        }
        
        conn_ref = conn;  // 保存连接引用，防止过早析构
        
        // 等待连接建立完成
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        
        MQ::Channel::ptr channel = conn->openChannel();
        
        if (!channel)
        {
            global_consume_errors++;
            return;
        }
        
        // 声明交换机和队列（所有线程使用同一个队列）
        google::protobuf::Map<std::string, std::string> tmp_map;
        std::string exchange_name = "qps_test_exchange";
        std::string queue_name = "qps_test_queue";
        
        channel->declareExchange(exchange_name, MQ::ExchangeType::DIRECT, config.durable, false, tmp_map);
        channel->declareQueue(queue_name, config.durable, false, false, tmp_map);
        channel->queueBind(exchange_name, queue_name, "qps_test_key");
        
        // 保存channel到stats
        stats->channel = channel;
        
        // 设置消费回调
        auto callback = make_consume_callback(thread_id, stats);
        
        std::string consumer_tag = "consumer_" + std::to_string(thread_id);
        if (!channel->basicConsume(consumer_tag, queue_name, false, callback))
        {
            global_consume_errors++;
            return;
        }
        
        // 等待开始消费信号（消费已经在运行，只是等待开始统计）
        while (!start_consuming.load())
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        
        // 持续消费直到收到足够消息（所有消费线程共享总消息数）
        int total_expected = config.publish_threads * config.messages_per_thread;
        int timeout_count = 0;
        while (global_consumed.load() < total_expected && timeout_count < 3000) // 30秒超时
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            timeout_count++;
        }
        
        // 等待所有消息处理完成
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        
        // 取消消费（不关闭连接，让连接保持打开直到测试结束）
        // if (channel) {
        //     channel->basicCancel();
        //     conn->closeChannel(channel);
        // }
    }
    catch (...)
    {
        global_consume_errors++;
    }
}

/**
 * @brief 运行单次QPS测试
 */
QPSRunResult runSingleQPSTest(const QPSTestConfig &config)
{
    QPSRunResult result;
    
    // 重置全局统计
    global_published = 0;
    global_consumed = 0;
    global_publish_errors = 0;
    global_consume_errors = 0;
    publish_times.clear();
    consume_times.clear();
    
    std::vector<std::vector<double>> publish_latencies(config.publish_threads);
    std::vector<std::shared_ptr<ThreadSafeStats>> consume_stats(config.consume_threads);
    
    // 保存连接和worker对象，确保在测试结束前不被析构
    std::vector<MQ::Connection::ptr> publish_connections(config.publish_threads);
    std::vector<MQ::Connection::ptr> consume_connections(config.consume_threads);
    std::vector<MQ::AsyncWorker::ptr> publish_workers(config.publish_threads);
    std::vector<MQ::AsyncWorker::ptr> consume_workers(config.consume_threads);
    
    std::vector<std::atomic<int>> published_counts(config.publish_threads);
    std::atomic<bool> start_consuming(false);
    
    // 创建消费线程的统计对象
    for (int i = 0; i < config.consume_threads; ++i)
    {
        consume_stats[i] = std::make_shared<ThreadSafeStats>();
    }
    
    // 启动消费线程（先启动，等待消息）
    std::vector<std::thread> consume_threads;
    for (int i = 0; i < config.consume_threads; ++i)
    {
        consume_threads.emplace_back(consume_thread, std::ref(config), i,
                                     consume_stats[i], std::ref(start_consuming),
                                     std::ref(consume_connections[i]), std::ref(consume_workers[i]));
        // 错开启动时间，避免同时创建连接（增加延迟以避免竞争）
        // 增加延迟，确保前一个线程的连接创建完成
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    
    // 等待消费线程就绪（增加等待时间，确保所有连接都建立完成）
    std::this_thread::sleep_for(std::chrono::milliseconds(3000));
    
    // 启动发布线程
    auto publish_start_time = std::chrono::high_resolution_clock::now();
    std::vector<std::thread> publish_threads;
    for (int i = 0; i < config.publish_threads; ++i)
    {
        publish_threads.emplace_back(publish_thread, std::ref(config), i,
                                     std::ref(publish_latencies[i]), std::ref(published_counts[i]),
                                     std::ref(publish_connections[i]), std::ref(publish_workers[i]));
        // 错开启动时间，避免同时创建连接（增加延迟以避免竞争）
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    
    // 开始消费（在发布完成前就开始，让消费线程准备好）
    start_consuming = true;
    
    // 等待所有发布线程完成
    for (auto &t : publish_threads)
    {
        if (t.joinable()) t.join();
    }
    auto publish_end_time = std::chrono::high_resolution_clock::now();
    
    // 等待所有消息被消费
    int total_expected = config.publish_threads * config.messages_per_thread;
    int timeout_seconds = 60;
    auto start_wait = std::chrono::high_resolution_clock::now();
    while (global_consumed.load() < total_expected)
    {
        auto now = std::chrono::high_resolution_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - start_wait);
        if (elapsed.count() > timeout_seconds)
        {
            ILOG("消费超时，已消费: %d / %d", global_consumed.load(), total_expected);
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    auto consume_end_time = std::chrono::high_resolution_clock::now();
    
    // 等待消费线程完成
    for (auto &t : consume_threads)
    {
        if (t.joinable()) t.join();
    }
    
    // 等待所有异步操作完成
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    
    // 手动关闭所有连接（在EventLoop线程还在运行时显式断开）
    // 注意：必须在EventLoop线程还在运行时调用disconnect
    for (auto &conn : publish_connections)
    {
        if (conn)
        {
            try {
                conn->disconnect();
            } catch (...) {
                // 忽略错误，继续清理
            }
        }
    }
    
    for (auto &conn : consume_connections)
    {
        if (conn)
        {
            try {
                conn->disconnect();
            } catch (...) {
                // 忽略错误，继续清理
            }
        }
    }
    
    // 等待连接关闭完成（TcpConnection析构需要时间）
    std::this_thread::sleep_for(std::chrono::milliseconds(3000));
    
    // 清空连接引用（此时连接应该已经关闭）
    publish_connections.clear();
    consume_connections.clear();
    
    // 再等待一段时间，确保所有连接完全关闭
    std::this_thread::sleep_for(std::chrono::milliseconds(2000));
    
    // 最后关闭worker，让EventLoop线程退出
    // 注意：必须在连接完全关闭后再关闭worker
    publish_workers.clear();
    consume_workers.clear();
    
    // 等待EventLoop线程退出（增加等待时间）
    std::this_thread::sleep_for(std::chrono::milliseconds(3000));
    
    // 计算统计结果
    result.total_messages = total_expected;
    result.published_messages = global_published.load();
    result.consumed_messages = global_consumed.load();
    result.publish_errors = global_publish_errors.load();
    result.consume_errors = global_consume_errors.load();
    
    std::chrono::duration<double> publish_duration = publish_end_time - publish_start_time;
    result.publish_time = publish_duration.count();
    result.publish_qps = result.published_messages / result.publish_time;
    
    std::chrono::duration<double> consume_duration = consume_end_time - publish_start_time;
    result.consume_time = consume_duration.count();
    result.consume_qps = result.consumed_messages / result.consume_time;
    
    result.end_to_end_time = consume_duration.count();
    result.end_to_end_qps = result.consumed_messages / result.end_to_end_time;
    
    // 合并延迟数据
    for (const auto &latencies : publish_latencies)
    {
        result.publish_latencies.insert(result.publish_latencies.end(), latencies.begin(), latencies.end());
    }
    for (const auto &stats : consume_stats)
    {
        std::lock_guard<std::mutex> lock(stats->mutex);
        result.e2e_latencies.insert(result.e2e_latencies.end(), 
                                     stats->latencies.begin(), stats->latencies.end());
    }
    
    result.calculateStats();
    
    return result;
}

/**
 * @brief 生成测试报告
 */
void generateReport(const std::vector<QPSRunResult> &results, const QPSTestConfig &config)
{
    std::ofstream file(config.report_file);
    if (!file.is_open())
    {
        ELOG("无法打开报告文件: %s", config.report_file.c_str());
        return;
    }
    
    auto now = std::chrono::system_clock::now();
    auto time_val = std::chrono::system_clock::to_time_t(now);
    std::stringstream ss;
    ss << std::put_time(std::localtime(&time_val), "%Y-%m-%d %H:%M:%S");
    
    file << "========================================\n";
    file << "  消息队列系统QPS压测报告\n";
    file << "========================================\n\n";
    
    file << "测试配置:\n";
    file << "  服务器: " << config.server_host << ":" << config.server_port << "\n";
    file << "  发布线程数: " << config.publish_threads << "\n";
    file << "  消费线程数: " << config.consume_threads << "\n";
    file << "  每线程消息数: " << config.messages_per_thread << "\n";
    file << "  消息大小: " << config.message_size << " 字节\n";
    file << "  持久化: " << (config.durable ? "是" : "否") << "\n";
    file << "  运行次数: " << config.runs << "\n\n";
    
    // 计算平均值和标准差
    auto calcStats = [](const std::vector<double> &data) -> std::pair<double, double>
    {
        if (data.empty()) return {0.0, 0.0};
        double sum = 0.0;
        for (double v : data) sum += v;
        double avg = sum / data.size();
        double variance = 0.0;
        for (double v : data)
        {
            variance += (v - avg) * (v - avg);
        }
        double std_dev = std::sqrt(variance / data.size());
        return {avg, std_dev};
    };
    
    std::vector<double> publish_qps_samples;
    std::vector<double> consume_qps_samples;
    std::vector<double> e2e_qps_samples;
    std::vector<double> e2e_latency_samples;
    
    for (const auto &r : results)
    {
        publish_qps_samples.push_back(r.publish_qps);
        consume_qps_samples.push_back(r.consume_qps);
        e2e_qps_samples.push_back(r.end_to_end_qps);
        e2e_latency_samples.push_back(r.avg_e2e_latency);
    }
    
    auto publish_qps_stats = calcStats(publish_qps_samples);
    auto consume_qps_stats = calcStats(consume_qps_samples);
    auto e2e_qps_stats = calcStats(e2e_qps_samples);
    auto e2e_latency_stats = calcStats(e2e_latency_samples);
    
    file << "========================================\n";
    file << "  测试结果（平均 " << config.runs << " 次运行）\n";
    file << "========================================\n\n";
    
    file << "发布性能:\n";
    file << "  发布QPS: " << std::fixed << std::setprecision(2) 
         << publish_qps_stats.first << " ± " << publish_qps_stats.second << "\n";
    if (!results.empty())
    {
        file << "  平均发布延迟: " << results[0].avg_publish_latency << " ms\n";
        file << "  P99发布延迟: " << results[0].p99_publish_latency << " ms\n";
    }
    file << "  发布成功率: " << std::fixed << std::setprecision(2)
         << (results.empty() ? 0.0 : results[0].success_rate) << "%\n\n";
    
    file << "消费性能:\n";
    file << "  消费QPS: " << std::fixed << std::setprecision(2)
         << consume_qps_stats.first << " ± " << consume_qps_stats.second << "\n";
    if (!results.empty())
    {
        file << "  平均消费延迟: " << results[0].avg_consume_latency << " ms\n";
        file << "  P99消费延迟: " << results[0].p99_consume_latency << " ms\n";
    }
    file << "\n";
    
    file << "端到端性能:\n";
    file << "  端到端QPS: " << std::fixed << std::setprecision(2)
         << e2e_qps_stats.first << " ± " << e2e_qps_stats.second << "\n";
    file << "  平均端到端延迟: " << std::fixed << std::setprecision(2)
         << e2e_latency_stats.first << " ± " << e2e_latency_stats.second << " ms\n";
    if (!results.empty())
    {
        file << "  P99端到端延迟: " << results[0].p99_e2e_latency << " ms\n";
    }
    file << "\n";
    
    file << "========================================\n";
    file << "报告生成时间: " << ss.str() << "\n";
    file << "========================================\n";
    
    file.close();
    ILOG("报告已保存到: %s", config.report_file.c_str());
}

/**
 * @brief 主函数
 */
int main(int argc, char *argv[])
{
    QPSTestConfig config;
    config.server_host = "127.0.0.1";
    config.server_port = 8889;
    config.publish_threads = 10;
    config.consume_threads = 10;
    config.messages_per_thread = 1000;
    config.message_size = 100;
    config.durable = false;
    config.warmup_messages = 100;
    config.runs = 3;
    config.report_file = "mq_qps_report.txt";
    
    // 解析命令行参数
    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        if (arg == "-h" || arg == "--host")
        {
            if (i + 1 < argc) config.server_host = argv[++i];
        }
        else if (arg == "-p" || arg == "--port")
        {
            if (i + 1 < argc) config.server_port = std::stoi(argv[++i]);
        }
        else if (arg == "--publish-threads")
        {
            if (i + 1 < argc) config.publish_threads = std::stoi(argv[++i]);
        }
        else if (arg == "--consume-threads")
        {
            if (i + 1 < argc) config.consume_threads = std::stoi(argv[++i]);
        }
        else if (arg == "-m" || arg == "--messages")
        {
            if (i + 1 < argc) config.messages_per_thread = std::stoi(argv[++i]);
        }
        else if (arg == "-s" || arg == "--size")
        {
            if (i + 1 < argc) config.message_size = std::stoi(argv[++i]);
        }
        else if (arg == "-d" || arg == "--durable")
        {
            config.durable = true;
        }
        else if (arg == "-r" || arg == "--runs")
        {
            if (i + 1 < argc) config.runs = std::stoi(argv[++i]);
        }
        else if (arg == "-f" || arg == "--file")
        {
            if (i + 1 < argc) config.report_file = argv[++i];
        }
        else if (arg == "--help")
        {
            std::cout << "用法: " << argv[0] << " [选项]\n\n";
            std::cout << "选项:\n";
            std::cout << "  -h, --host HOST         服务器地址 (默认: 127.0.0.1)\n";
            std::cout << "  -p, --port PORT         服务器端口 (默认: 8889)\n";
            std::cout << "  --publish-threads N     发布线程数 (默认: 10)\n";
            std::cout << "  --consume-threads N     消费线程数 (默认: 10)\n";
            std::cout << "  -m, --messages N        每线程消息数 (默认: 1000)\n";
            std::cout << "  -s, --size N            消息大小/字节 (默认: 100)\n";
            std::cout << "  -d, --durable           启用持久化\n";
            std::cout << "  -r, --runs N            运行次数 (默认: 3)\n";
            std::cout << "  -f, --file FILE         报告文件路径 (默认: mq_qps_report.txt)\n";
            std::cout << "  --help                  显示此帮助信息\n";
            return 0;
        }
    }
    
    ILOG("=== 消息队列系统QPS压测工具 ===");
    ILOG("服务器: %s:%d", config.server_host.c_str(), config.server_port);
    ILOG("发布线程: %d, 消费线程: %d", config.publish_threads, config.consume_threads);
    ILOG("每线程消息数: %d, 消息大小: %d 字节", config.messages_per_thread, config.message_size);
    ILOG("持久化: %s, 运行次数: %d", config.durable ? "是" : "否", config.runs);
    ILOG("================================");
    
    std::vector<QPSRunResult> results;
    
    // 运行多次测试
    for (int i = 0; i < config.runs; ++i)
    {
        ILOG("\n[%d/%d] 运行QPS测试...", i + 1, config.runs);
        QPSRunResult result = runSingleQPSTest(config);
        results.push_back(result);
        
        ILOG("发布QPS: %.2f, 消费QPS: %.2f, 端到端QPS: %.2f",
             result.publish_qps, result.consume_qps, result.end_to_end_qps);
        ILOG("已发布: %d, 已消费: %d, 成功率: %.2f%%",
             result.published_messages, result.consumed_messages, result.success_rate);
    }
    
    // 生成报告
    generateReport(results, config);
    
    return 0;
}

