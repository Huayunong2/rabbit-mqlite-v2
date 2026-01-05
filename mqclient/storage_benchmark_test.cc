/**
 * @file storage_benchmark_test.cc
 * @brief 存储后端性能对比压测工具（增强版）
 * 
 * 该工具用于对比 SQLite 和 Redis 两种存储后端的性能差异
 * 支持多种测试场景：
 * - 不同操作类型（读、写、混合）
 * - 不同数据大小
 * - 不同并发度
 * - 多次运行取平均值
 * - 详细的性能指标统计
 * - CSV格式数据导出
 */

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
#include <map>
#include <random>
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"

// 操作类型枚举
enum class OperationType
{
    READ_ONLY,    // 只读操作
    WRITE_ONLY,   // 只写操作
    MIXED         // 混合操作（读写混合）
};

// 测试场景配置
struct TestScenario
{
    std::string name;              // 场景名称
    int thread_count;             // 并发线程数
    int operations_per_thread;    // 每线程操作数
    OperationType op_type;        // 操作类型
    int data_size;                // 数据大小（字节）
    double read_ratio;             // 读操作比例（0.0-1.0，仅用于MIXED模式）
};

// 压测配置
struct StorageBenchmarkConfig
{
    int warmup_operations;         // 预热操作数
    int runs;                      // 运行次数（用于取平均值）
    std::string sqlite_db_path;    // SQLite 数据库路径
    std::string redis_connection;  // Redis 连接字符串
    std::string report_file;       // 报告文件路径
    std::string csv_file;          // CSV数据文件路径
    std::vector<TestScenario> scenarios; // 测试场景列表
};

// 单次运行结果
struct RunResult
{
    std::string storage_type;      // 存储类型名称
    std::string scenario_name;     // 场景名称
    int total_operations;          // 总操作数
    int success_count;             // 成功操作数
    int fail_count;                // 失败操作数
    double total_time;             // 总耗时（秒）
    double ops_per_second;          // 每秒操作数（OPS）
    std::vector<double> latencies; // 所有操作的延迟（毫秒）
    double min_latency;            // 最小延迟
    double max_latency;            // 最大延迟
    double avg_latency;            // 平均延迟
    double p50_latency;            // P50 延迟（中位数）
    double p90_latency;            // P90 延迟
    double p95_latency;            // P95 延迟
    double p99_latency;            // P99 延迟
    double p999_latency;           // P99.9 延迟
    double std_dev;                // 标准差
    double cv;                     // 变异系数（CV = std_dev / avg）
    std::vector<double> throughput_samples; // 吞吐量采样（每秒）
    
    // 计算成功率
    double success_rate() const
    {
        if (total_operations == 0)
            return 0.0;
        return (double)success_count / total_operations * 100.0;
    }

    // 计算延迟统计
    void calculateLatencyStats()
    {
        if (latencies.empty())
            return;

        // 排序以便计算百分位数
        std::sort(latencies.begin(), latencies.end());

        min_latency = latencies.front();
        max_latency = latencies.back();

        // 计算平均值
        double sum = 0.0;
        for (double lat : latencies)
        {
            sum += lat;
        }
        avg_latency = sum / latencies.size();

        // 计算百分位数
        p50_latency = percentile(latencies, 50.0);
        p90_latency = percentile(latencies, 90.0);
        p95_latency = percentile(latencies, 95.0);
        p99_latency = percentile(latencies, 99.0);
        p999_latency = percentile(latencies, 99.9);

        // 计算标准差
        double variance = 0.0;
        for (double lat : latencies)
        {
            variance += (lat - avg_latency) * (lat - avg_latency);
        }
        std_dev = std::sqrt(variance / latencies.size());
        
        // 计算变异系数（CV）
        cv = (avg_latency > 0) ? (std_dev / avg_latency) : 0.0;
    }

private:
    // 计算百分位数
    double percentile(const std::vector<double> &data, double p)
    {
        if (data.empty())
            return 0.0;
        double index = (p / 100.0) * (data.size() - 1);
        int lower = static_cast<int>(std::floor(index));
        int upper = static_cast<int>(std::ceil(index));
        if (lower == upper)
        {
            return data[lower];
        }
        double weight = index - lower;
        return data[lower] * (1 - weight) + data[upper] * weight;
    }
};

// 多次运行的平均结果
struct AverageResult
{
    std::string storage_type;
    std::string scenario_name;
    int runs;                      // 运行次数
    double avg_ops_per_second;    // 平均吞吐量
    double std_ops_per_second;     // 吞吐量标准差
    double avg_latency;            // 平均延迟
    double std_latency;             // 延迟标准差
    double avg_p99_latency;        // 平均P99延迟
    double avg_success_rate;       // 平均成功率
    std::vector<RunResult> run_results; // 所有运行结果
};

// 全局统计（线程安全）
std::mutex stats_mutex;
std::vector<double> global_latencies;
std::atomic<int> global_success_count(0);
std::atomic<int> global_fail_count(0);
std::atomic<int> global_read_count(0);
std::atomic<int> global_write_count(0);
std::vector<std::pair<double, int>> throughput_timeline; // (时间戳, 累计操作数)

/**
 * @brief 生成指定大小的随机字符串
 */
std::string generateRandomString(int size)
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
 * @brief 执行读操作
 */
bool executeReadOperation(MQ::IStorageBackend::ptr storage, const std::string &key)
{
    std::string storage_type = storage->getStorageType();
    
    if (storage_type == "SQLite")
    {
        std::string select_sql = "SELECT value FROM test_table WHERE key = '" + key + "';";
        struct QueryResult
        {
            bool success;
        };
        QueryResult query_result = {false};
        
        auto callback = [](void *user_data, int argc, char **argv, char **col_names) -> int
        {
            QueryResult *result = static_cast<QueryResult *>(user_data);
            if (argc > 0 && argv[0] != nullptr)
            {
                result->success = true;
            }
            return 0;
        };
        
        int (*callback_ptr)(void *, int, char **, char **) = +callback;
        return storage->exec(select_sql, callback_ptr, &query_result) && query_result.success;
    }
#ifdef ENABLE_REDIS
    else if (storage_type == "Redis")
    {
        std::string get_cmd = "GET " + key;
        struct QueryResult
        {
            bool success;
        };
        QueryResult query_result = {false};
        
        auto callback = [](void *user_data, int argc, char **argv, char **col_names) -> int
        {
            QueryResult *result = static_cast<QueryResult *>(user_data);
            if (argc > 0 && argv[0] != nullptr)
            {
                result->success = true;
            }
            return 0;
        };
        
        int (*callback_ptr)(void *, int, char **, char **) = +callback;
        return storage->exec(get_cmd, callback_ptr, &query_result) && query_result.success;
    }
#endif
    return false;
}

/**
 * @brief 执行写操作
 */
bool executeWriteOperation(MQ::IStorageBackend::ptr storage, const std::string &key, const std::string &value)
{
    std::string storage_type = storage->getStorageType();
    
    if (storage_type == "SQLite")
    {
        // 创建表（如果不存在）
        std::string create_sql = "CREATE TABLE IF NOT EXISTS test_table (key TEXT PRIMARY KEY, value TEXT);";
        if (!storage->exec(create_sql, nullptr, nullptr))
        {
            return false;
        }
        
        // 插入或替换数据
        std::string insert_sql = "INSERT OR REPLACE INTO test_table (key, value) VALUES ('" + key + "', '" + value + "');";
        return storage->exec(insert_sql, nullptr, nullptr);
    }
#ifdef ENABLE_REDIS
    else if (storage_type == "Redis")
    {
        std::string set_cmd = "SET " + key + " " + value;
        return storage->exec(set_cmd, nullptr, nullptr);
    }
#endif
    return false;
}

/**
 * @brief 初始化测试数据（预热）
 */
void initializeTestData(MQ::IStorageBackend::ptr storage, int count, int data_size)
{
    for (int i = 0; i < count; ++i)
    {
        std::string key = "test_key_" + std::to_string(i);
        std::string value = generateRandomString(data_size);
        executeWriteOperation(storage, key, value);
    }
}

/**
 * @brief 工作线程函数
 */
void worker_thread(MQ::IStorageBackend::ptr storage,
                   const TestScenario &scenario,
                   int thread_id,
                   std::atomic<int> &completed_count,
                   std::atomic<int> &read_count,
                   std::atomic<int> &write_count)
{
    static std::random_device rd;
    static thread_local std::mt19937 gen(rd());
    std::uniform_real_distribution<double> dis(0.0, 1.0);
    
    int total_ops = scenario.operations_per_thread;
    int read_ops = 0;
    int write_ops = 0;
    
    // 根据操作类型分配操作
    if (scenario.op_type == OperationType::READ_ONLY)
    {
        read_ops = total_ops;
    }
    else if (scenario.op_type == OperationType::WRITE_ONLY)
    {
        write_ops = total_ops;
    }
    else // MIXED
    {
        read_ops = static_cast<int>(total_ops * scenario.read_ratio);
        write_ops = total_ops - read_ops;
    }
    
    int read_idx = 0;
    int write_idx = 0;
    
    for (int i = 0; i < total_ops; ++i)
    {
        bool is_read = false;
        std::string key;
        
        // 决定是读还是写
        if (scenario.op_type == OperationType::READ_ONLY)
        {
            is_read = true;
        }
        else if (scenario.op_type == OperationType::WRITE_ONLY)
        {
            is_read = false;
        }
        else // MIXED
        {
            // 根据比例随机决定
            if (read_idx < read_ops && write_idx < write_ops)
            {
                is_read = (dis(gen) < scenario.read_ratio);
            }
            else if (read_idx < read_ops)
            {
                is_read = true;
            }
            else
            {
                is_read = false;
            }
        }
        
        if (is_read)
        {
            // 读操作：随机选择一个已存在的键
            int key_id = read_idx % (scenario.operations_per_thread * 2); // 假设有足够的键
            key = "test_key_" + std::to_string(key_id);
            read_idx++;
        }
        else
        {
            // 写操作：使用新的键
            int key_id = thread_id * scenario.operations_per_thread + write_idx;
            key = "test_key_" + std::to_string(key_id);
            write_idx++;
        }
        
        // 记录操作开始时间
        auto start_time = std::chrono::high_resolution_clock::now();
        
        // 执行操作
        bool success = false;
        if (is_read)
        {
            success = executeReadOperation(storage, key);
            if (success) read_count++;
        }
        else
        {
            std::string value = generateRandomString(scenario.data_size);
            success = executeWriteOperation(storage, key, value);
            if (success) write_count++;
        }
        
        // 记录操作结束时间
        auto end_time = std::chrono::high_resolution_clock::now();
        
        // 计算延迟（微秒转毫秒）
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time);
        double latency_ms = duration.count() / 1000.0;
        
        // 更新统计（线程安全）
        {
            std::lock_guard<std::mutex> lock(stats_mutex);
            global_latencies.push_back(latency_ms);
            
            // 记录吞吐量时间线（每秒采样一次）
            double timestamp = std::chrono::duration<double>(start_time.time_since_epoch()).count();
            throughput_timeline.push_back({timestamp, completed_count.load()});
        }
        
        if (success)
        {
            global_success_count++;
        }
        else
        {
            global_fail_count++;
        }
        
        completed_count++;
    }
}

/**
 * @brief 运行单次压测
 */
RunResult runSingleBenchmark(MQ::StorageType storage_type,
                            const std::string &connection_string,
                            const TestScenario &scenario)
{
    RunResult result;
    
    // 创建存储后端
    MQ::IStorageBackend::ptr storage = MQ::StorageFactory::create(storage_type, connection_string);
    if (storage == nullptr)
    {
        ELOG("创建存储后端失败");
        return result;
    }
    
    result.storage_type = storage->getStorageType();
    result.scenario_name = scenario.name;
    
    // 初始化测试数据（预热）
    initializeTestData(storage, scenario.operations_per_thread * 2, scenario.data_size);
    
    // 重置统计
    global_latencies.clear();
    global_success_count = 0;
    global_fail_count = 0;
    global_read_count = 0;
    global_write_count = 0;
    throughput_timeline.clear();
    
    // 准备原子计数器
    std::atomic<int> completed_count(0);
    std::atomic<int> read_count(0);
    std::atomic<int> write_count(0);
    
    // 记录测试开始时间
    auto start_time = std::chrono::high_resolution_clock::now();
    
    // 创建并启动工作线程
    std::vector<std::thread> threads;
    for (int i = 0; i < scenario.thread_count; ++i)
    {
        threads.emplace_back(
            worker_thread,
            storage,
            std::ref(scenario),
            i,
            std::ref(completed_count),
            std::ref(read_count),
            std::ref(write_count));
    }
    
    // 等待所有线程完成
    for (auto &t : threads)
    {
        if (t.joinable())
        {
            t.join();
        }
    }
    
    // 记录测试结束时间
    auto end_time = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> elapsed = end_time - start_time;
    result.total_time = elapsed.count();
    
    // 计算统计结果
    result.total_operations = scenario.thread_count * scenario.operations_per_thread;
    result.success_count = global_success_count.load();
    result.fail_count = global_fail_count.load();
    result.ops_per_second = result.total_operations / result.total_time;
    
    // 计算延迟统计
    result.latencies = global_latencies;
    result.calculateLatencyStats();
    
    // 计算吞吐量采样（每秒）
    if (!throughput_timeline.empty())
    {
        double start_ts = throughput_timeline.front().first;
        double end_ts = throughput_timeline.back().first;
        double duration = end_ts - start_ts;
        
        if (duration > 0)
        {
            int samples = std::min(100, static_cast<int>(duration)); // 最多100个采样点
            double interval = duration / samples;
            
            for (int i = 0; i < samples; ++i)
            {
                double ts = start_ts + i * interval;
                // 找到该时间点的累计操作数（简化实现）
                int ops = static_cast<int>((i + 1) * result.total_operations / samples);
                result.throughput_samples.push_back(ops / interval);
            }
        }
    }
    
    // 关闭存储连接
    storage->close();
    
    return result;
}

/**
 * @brief 运行多次压测并计算平均值
 */
AverageResult runMultipleBenchmarks(MQ::StorageType storage_type,
                                   const std::string &connection_string,
                                   const TestScenario &scenario,
                                   int runs)
{
    AverageResult avg_result;
    avg_result.storage_type = (storage_type == MQ::StorageType::SQLITE) ? "SQLite" : "Redis";
    avg_result.scenario_name = scenario.name;
    avg_result.runs = runs;
    
    std::vector<double> ops_samples;
    std::vector<double> latency_samples;
    std::vector<double> p99_samples;
    std::vector<double> success_rate_samples;
    
    for (int i = 0; i < runs; ++i)
    {
        ILOG("运行 %s - %s (第 %d/%d 次)...", avg_result.storage_type.c_str(), scenario.name.c_str(), i + 1, runs);
        RunResult result = runSingleBenchmark(storage_type, connection_string, scenario);
        avg_result.run_results.push_back(result);
        
        ops_samples.push_back(result.ops_per_second);
        latency_samples.push_back(result.avg_latency);
        p99_samples.push_back(result.p99_latency);
        success_rate_samples.push_back(result.success_rate());
    }
    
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
    
    auto ops_stats = calcStats(ops_samples);
    auto latency_stats = calcStats(latency_samples);
    auto p99_stats = calcStats(p99_samples);
    auto success_stats = calcStats(success_rate_samples);
    
    avg_result.avg_ops_per_second = ops_stats.first;
    avg_result.std_ops_per_second = ops_stats.second;
    avg_result.avg_latency = latency_stats.first;
    avg_result.std_latency = latency_stats.second;
    avg_result.avg_p99_latency = p99_stats.first;
    avg_result.avg_success_rate = success_stats.first;
    
    return avg_result;
}

/**
 * @brief 生成CSV格式的详细数据
 */
void generateCSVReport(const std::vector<AverageResult> &sqlite_results,
                      const std::vector<AverageResult> &redis_results,
                      const std::string &filename)
{
    std::ofstream file(filename);
    if (!file.is_open())
    {
        ELOG("无法打开CSV文件: %s", filename.c_str());
        return;
    }
    
    // CSV头部
    file << "Storage,Scenario,Runs,Avg_OPS,Std_OPS,Avg_Latency_ms,Std_Latency_ms,"
         << "P50_ms,P90_ms,P95_ms,P99_ms,P999_ms,CV,Success_Rate%\n";
    
    // SQLite数据
    for (const auto &result : sqlite_results)
    {
        if (!result.run_results.empty())
        {
            const auto &r = result.run_results[0];
            file << result.storage_type << ","
                 << result.scenario_name << ","
                 << result.runs << ","
                 << std::fixed << std::setprecision(2) << result.avg_ops_per_second << ","
                 << result.std_ops_per_second << ","
                 << result.avg_latency << ","
                 << result.std_latency << ","
                 << r.p50_latency << ","
                 << r.p90_latency << ","
                 << r.p95_latency << ","
                 << r.p99_latency << ","
                 << r.p999_latency << ","
                 << r.cv << ","
                 << result.avg_success_rate << "\n";
        }
    }
    
    // Redis数据
    for (const auto &result : redis_results)
    {
        if (!result.run_results.empty())
        {
            const auto &r = result.run_results[0];
            file << result.storage_type << ","
                 << result.scenario_name << ","
                 << result.runs << ","
                 << std::fixed << std::setprecision(2) << result.avg_ops_per_second << ","
                 << result.std_ops_per_second << ","
                 << result.avg_latency << ","
                 << result.std_latency << ","
                 << r.p50_latency << ","
                 << r.p90_latency << ","
                 << r.p95_latency << ","
                 << r.p99_latency << ","
                 << r.p999_latency << ","
                 << r.cv << ","
                 << result.avg_success_rate << "\n";
        }
    }
    
    file.close();
    ILOG("CSV数据已保存到: %s", filename.c_str());
}

/**
 * @brief 生成详细对比报告
 */
void generateDetailedReport(const std::vector<AverageResult> &sqlite_results,
                           const std::vector<AverageResult> &redis_results,
                           const StorageBenchmarkConfig &config,
                           const std::string &filename)
{
    std::ofstream file(filename);
    if (!file.is_open())
    {
        ELOG("无法打开报告文件: %s", filename.c_str());
        return;
    }
    
    auto now = std::chrono::system_clock::now();
    auto time_val = std::chrono::system_clock::to_time_t(now);
    std::stringstream ss;
    ss << std::put_time(std::localtime(&time_val), "%Y-%m-%d %H:%M:%S");
    
    file << "========================================\n";
    file << "  存储后端性能对比压测报告（增强版）\n";
    file << "========================================\n\n";
    
    file << "测试配置:\n";
    file << "  运行次数: " << config.runs << "\n";
    file << "  预热操作数: " << config.warmup_operations << "\n";
    file << "  测试场景数: " << config.scenarios.size() << "\n";
    file << "  SQLite 数据库路径: " << config.sqlite_db_path << "\n";
    file << "  Redis 连接: " << config.redis_connection << "\n\n";
    
    // 为每个场景生成对比
    for (size_t i = 0; i < config.scenarios.size() && i < sqlite_results.size(); ++i)
    {
        const auto &scenario = config.scenarios[i];
        const auto &sqlite = sqlite_results[i];
        
        file << "========================================\n";
        file << "  场景 " << (i + 1) << ": " << scenario.name << "\n";
        file << "========================================\n";
        file << "  配置: " << scenario.thread_count << " 线程, "
             << scenario.operations_per_thread << " 操作/线程, "
             << scenario.data_size << " 字节/操作\n";
        file << "  操作类型: ";
        if (scenario.op_type == OperationType::READ_ONLY)
            file << "只读\n";
        else if (scenario.op_type == OperationType::WRITE_ONLY)
            file << "只写\n";
        else
            file << "混合 (读比例: " << (scenario.read_ratio * 100) << "%)\n";
        file << "\n";
        
        file << "  SQLite 性能指标 (平均 " << config.runs << " 次运行):\n";
        file << "    吞吐量: " << std::fixed << std::setprecision(2) 
             << sqlite.avg_ops_per_second << " ± " << sqlite.std_ops_per_second << " OPS\n";
        file << "    平均延迟: " << sqlite.avg_latency << " ± " << sqlite.std_latency << " ms\n";
        file << "    P99延迟: " << sqlite.avg_p99_latency << " ms\n";
        file << "    成功率: " << sqlite.avg_success_rate << "%\n";
        
#ifdef ENABLE_REDIS
        if (i < redis_results.size())
        {
            const auto &redis = redis_results[i];
            file << "\n  Redis 性能指标 (平均 " << config.runs << " 次运行):\n";
            file << "    吞吐量: " << std::fixed << std::setprecision(2)
                 << redis.avg_ops_per_second << " ± " << redis.std_ops_per_second << " OPS\n";
            file << "    平均延迟: " << redis.avg_latency << " ± " << redis.std_latency << " ms\n";
            file << "    P99延迟: " << redis.avg_p99_latency << " ms\n";
            file << "    成功率: " << redis.avg_success_rate << "%\n";
            
            file << "\n  性能对比:\n";
            double ops_ratio = redis.avg_ops_per_second / sqlite.avg_ops_per_second;
            double latency_ratio = sqlite.avg_latency / redis.avg_latency;
            file << "    吞吐量: Redis 是 SQLite 的 " << std::fixed << std::setprecision(2) 
                 << ops_ratio << " 倍\n";
            file << "    延迟: Redis 比 SQLite 快 " << latency_ratio << " 倍\n";
        }
#endif
        file << "\n";
    }
    
    file << "========================================\n";
    file << "报告生成时间: " << ss.str() << "\n";
    file << "========================================\n";
    
    file.close();
    ILOG("详细报告已保存到: %s", filename.c_str());
}

/**
 * @brief 主函数
 */
int main(int argc, char *argv[])
{
    StorageBenchmarkConfig config;
    config.warmup_operations = 100;
    config.runs = 3; // 默认运行3次取平均值
    config.sqlite_db_path = "./storage_benchmark_sqlite.db";
    config.redis_connection = "127.0.0.1:6379:0";
    config.report_file = "storage_comparison_report.txt";
    config.csv_file = "storage_comparison_data.csv";
    
    // 默认测试场景（简化版，可根据需要调整）
    config.scenarios = {
        {"低并发-只读", 2, 200, OperationType::READ_ONLY, 100, 0.0},
        {"低并发-只写", 2, 200, OperationType::WRITE_ONLY, 100, 0.0},
        {"低并发-混合", 2, 200, OperationType::MIXED, 100, 0.7},
        {"中并发-混合", 5, 300, OperationType::MIXED, 100, 0.7},
        {"高并发-混合", 10, 500, OperationType::MIXED, 100, 0.7}
    };
    
    // 解析命令行参数
    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        if (arg == "-r" || arg == "--runs")
        {
            if (i + 1 < argc)
            {
                config.runs = std::stoi(argv[++i]);
            }
        }
        else if (arg == "-w" || arg == "--warmup")
        {
            if (i + 1 < argc)
            {
                config.warmup_operations = std::stoi(argv[++i]);
            }
        }
        else if (arg == "-s" || arg == "--sqlite")
        {
            if (i + 1 < argc)
            {
                config.sqlite_db_path = argv[++i];
            }
        }
        else if (arg == "--redis")
        {
            if (i + 1 < argc)
            {
                config.redis_connection = argv[++i];
            }
        }
        else if (arg == "-f" || arg == "--file")
        {
            if (i + 1 < argc)
            {
                config.report_file = argv[++i];
            }
        }
        else if (arg == "--csv")
        {
            if (i + 1 < argc)
            {
                config.csv_file = argv[++i];
            }
        }
        else if (arg == "-h" || arg == "--help")
        {
            std::cout << "用法: " << argv[0] << " [选项]\n\n";
            std::cout << "选项:\n";
            std::cout << "  -r, --runs N           运行次数（用于取平均值，默认: 3）\n";
            std::cout << "  -w, --warmup N         预热操作数 (默认: 100)\n";
            std::cout << "  -s, --sqlite PATH      SQLite 数据库路径\n";
            std::cout << "  --redis CONN           Redis 连接字符串\n";
            std::cout << "  -f, --file FILE        报告文件路径\n";
            std::cout << "  --csv FILE             CSV数据文件路径\n";
            std::cout << "  -h, --help             显示此帮助信息\n";
            return 0;
        }
    }
    
    ILOG("=== 存储后端性能对比压测工具（增强版） ===");
    ILOG("运行次数: %d", config.runs);
    ILOG("测试场景数: %zu", config.scenarios.size());
    ILOG("================================");
    
    std::vector<AverageResult> sqlite_results;
    std::vector<AverageResult> redis_results;
    
    // 运行所有场景的SQLite测试
    for (size_t i = 0; i < config.scenarios.size(); ++i)
    {
        const auto &scenario = config.scenarios[i];
        ILOG("\n[%zu/%zu] 测试场景: %s", i + 1, config.scenarios.size(), scenario.name.c_str());
        AverageResult result = runMultipleBenchmarks(
            MQ::StorageType::SQLITE,
            config.sqlite_db_path,
            scenario,
            config.runs);
        sqlite_results.push_back(result);
    }
    
#ifdef ENABLE_REDIS
    // 运行所有场景的Redis测试
    for (size_t i = 0; i < config.scenarios.size(); ++i)
    {
        const auto &scenario = config.scenarios[i];
        ILOG("\n[%zu/%zu] 测试场景: %s", i + 1, config.scenarios.size(), scenario.name.c_str());
        AverageResult result = runMultipleBenchmarks(
            MQ::StorageType::REDIS,
            config.redis_connection,
            scenario,
            config.runs);
        redis_results.push_back(result);
    }
    
    // 生成报告
    generateDetailedReport(sqlite_results, redis_results, config, config.report_file);
    generateCSVReport(sqlite_results, redis_results, config.csv_file);
#else
    ILOG("\n注意: Redis 支持未启用，只测试 SQLite");
    ILOG("要启用 Redis，请在编译时添加 -DENABLE_REDIS 选项");
    std::vector<AverageResult> empty_redis_results; // 空的Redis结果
    generateDetailedReport(sqlite_results, empty_redis_results, config, config.report_file);
    generateCSVReport(sqlite_results, empty_redis_results, config.csv_file);
#endif
    
    return 0;
}
