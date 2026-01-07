# RabbitMQ-Lite-V2

<div align="center">

![C++](https://img.shields.io/badge/C++-14-blue.svg)
![License](https://img.shields.io/badge/license-MIT-green.svg)
![Platform](https://img.shields.io/badge/platform-Linux-lightgrey.svg)
![SQLite](https://img.shields.io/badge/SQLite-3-blue.svg)
![Redis](https://img.shields.io/badge/Redis-Optional-red.svg)

**一个轻量级、高性能的消息队列系统实现**

[功能特性](#功能特性) • [快速开始](#快速开始) • [性能测试](#性能测试) • [存储后端](#存储后端) • [项目结构](#项目结构)

</div>

---

## 目录

- [项目简介](#项目简介)
- [功能特性](#功能特性)
- [技术栈](#技术栈)
- [快速开始](#快速开始)
- [项目结构](#项目结构)
- [性能测试](#性能测试)
- [存储后端](#存储后端)
- [使用示例](#使用示例)
- [编译说明](#编译说明)
- [常见问题](#常见问题)

---

## 项目简介

RabbitMQ-Lite 是一个基于 C++14 实现的轻量级消息队列系统，参考 RabbitMQ 的设计理念，提供了完整的消息队列功能。

主要功能包括：
- 交换机（Exchange）管理：支持多种路由模式
- 队列（Queue）管理：消息持久化和非持久化
- 绑定（Binding）管理：灵活的队列-交换机绑定
- 消费者（Consumer）管理：多消费者负载均衡
- 多态存储后端：支持 SQLite 和 Redis 两种存储
- 高性能：存储后端读操作可达 46,000+ OPS，混合读写场景约 800 OPS（SQLite）

---

## 功能特性

### 核心功能

| 功能模块 | 说明 | 状态 |
|---------|------|------|
| 消息发布 | 支持通过交换机发布消息 | 已实现 |
| 消息消费 | 支持多消费者并发消费 | 已实现 |
| 交换机管理 | 声明、删除、查询交换机 | 已实现 |
| 队列管理 | 声明、删除、查询队列 | 已实现 |
| 绑定管理 | 队列与交换机的绑定关系 | 已实现 |
| 消息持久化 | 支持持久化和非持久化消息 | 已实现 |
| 存储后端 | SQLite（默认）/ Redis（可选） | 已实现 |

### 技术特性

- 线程安全：多线程并发访问支持
- 高性能：基于 Muduo 网络库，异步非阻塞
- 协议缓冲：使用 Protobuf 进行消息序列化
- 多态设计：存储后端可插拔，高内聚低耦合
- 易于扩展：清晰的模块化设计

---

## 技术栈

- **语言**: C++14
- **网络库**: [Muduo](https://github.com/chenshuo/muduo)
- **序列化**: Protocol Buffers
- **存储**: SQLite3 / Redis (hiredis)
- **测试**: Google Test
- **构建**: Makefile

---

## 快速开始

### 环境要求

- Linux 系统（推荐 Ubuntu 18.04+）
- GCC 7.0+ 或 Clang 5.0+
- CMake 3.10+（可选）

### 依赖安装

```bash
# Ubuntu/Debian
sudo apt-get update
sudo apt-get install -y \
    build-essential \
    libprotobuf-dev \
    protobuf-compiler \
    libsqlite3-dev \
    libhiredis-dev  # Redis 支持（可选）

# CentOS/RHEL
sudo yum install -y \
    gcc-c++ \
    protobuf-devel \
    sqlite-devel \
    hiredis-devel  # Redis 支持（可选）
```

### 编译项目

```bash
# 1. 克隆项目
git clone <your-gitee-repo-url>
cd rabbitmq-lite

# 2. 编译 Muduo 库（必需步骤）
# ⚠️ 注意：项目依赖 muduo 网络库，需要先编译 muduo 库
cd mqthird/muduo
make
# 这会自动编译并生成 libmuduo_base.a 和 libmuduo_net.a 到 ../lib 目录

# 3. 编译服务器
cd ../../mqserver
make

# 4. 编译客户端
cd ../mqclient
make

# 5. 编译存储后端压测工具（不依赖 muduo，可直接编译）
cd mqclient
make storage_benchmark_test
```

### 运行示例

```bash
# 1. 启动服务器（默认使用 SQLite）
cd mqserver
./mq_server

# 2. 在另一个终端运行发布客户端
cd mqclient
./public_client

# 3. 在第三个终端运行消费客户端
cd mqclient
./consume_client
```

---

## 项目结构

```
rabbitmq-lite/
├── mqcommon/              # 公共模块
│   ├── mq_helper.hpp      # 工具类（文件操作、SQLite、Redis）
│   ├── mq_threadpool.hpp  # 线程池实现
│   ├── mq_logger.hpp      # 日志系统
│   └── *.proto            # Protobuf 协议定义
│
├── mqserver/              # 服务器模块
│   ├── mq_broker.hpp      # 消息代理（Server）
│   ├── mq_host.hpp        # 虚拟主机（VirtualHost）
│   ├── mq_exchange.hpp    # 交换机管理
│   ├── mq_queue.hpp       # 队列管理
│   ├── mq_binding.hpp     # 绑定管理
│   ├── mq_channel.hpp     # 通道处理
│   ├── mq_consumer.hpp    # 消费者管理
│   └── mq_server.cc       # 服务器入口
│
├── mqclient/              # 客户端模块
│   ├── public_client.cc   # 消息发布客户端
│   ├── consume_client.cc  # 消息消费客户端
│   ├── storage_benchmark_test.cc  # 存储后端性能测试
│   └── makefile
│
└── mqthird/               # 第三方库
    └── muduo/             # Muduo 网络库
```

---

## 性能测试

### 测试工具说明

项目包含两种测试工具：

1. **storage_benchmark_test** - 存储后端性能测试
   - 直接测试 SQLite/Redis 的读写性能
   - 用于存储后端选型和性能瓶颈分析
   - 注意：不能代表整个MQ系统的QPS

2. **mq_qps_test** - 消息队列系统QPS测试
   - 测试完整的发布→路由→队列→消费流程
   - 包含网络通信、序列化、路由等所有环节
   - 用于评估MQ系统的实际吞吐量

mq_qps_test 测试完整的系统流程，包括TCP连接、协议编解码、Exchange/Queue声明、路由绑定、消息发布（序列化）、消息消费（反序列化）、ACK确认等环节。支持多线程并发测试，统计QPS、延迟（平均、P99）、成功率等指标，多次运行取平均值。

### 消息队列系统QPS测试结果

测试方法：
- 测试完整的MQ系统流程（网络、序列化、路由、队列、消费）
- 消息大小：100 字节
- 非持久化消息
- 测试时间：2026-01-07

| 发布线程数 | 消费线程数 | 每线程消息数 | 发布QPS | 消费QPS | 端到端QPS | 平均延迟(ms) | P99延迟(ms) | 成功率 |
|-----------|-----------|------------|---------|---------|----------|-------------|------------|--------|
| 5 | 5 | 100 | 1,163 | 1,163 | 1,163 | 96.84 | 212.14 | 100% |
| 10 | 10 | 1000 | 5,301 | 4,253 | 4,253 | 0.68 | 2.38 | 100% |

性能特点：
- 端到端QPS可达 4,200+（10线程，1000消息/线程）
- 发布延迟约 0.68ms，消费延迟接近0
- 端到端延迟约 96-872ms（平均），P99延迟约 212-1253ms
- 所有测试场景成功率均为 100%

### 测试环境

硬件配置：
- CPU: Intel(R) Xeon(R) Platinum (4 核心，2 线程/核心)
- 内存: 14 GB
- 存储: SSD (79 GB 可用)
- 操作系统: Ubuntu 24.04.2 LTS
- 内核版本: Linux 6.8.0-63-generic
- 编译器: GCC (C++14)

### 存储后端性能对比

**测试方法**：
- 每个场景运行 **3 次**，取平均值和标准差
- 预热操作数：100
- 数据大小：100 字节/操作
- 测试时间：2026-01-07
- **测试内容**：直接对存储后端执行 SELECT/INSERT 操作（不经过MQ系统）

#### SQLite 性能测试结果

| 测试场景 | 线程数 | 操作数/线程 | 操作类型 | 吞吐量 (OPS) | 平均延迟 (ms) | P99延迟 (ms) | 成功率 |
|---------|--------|------------|---------|-------------|--------------|-------------|--------|
| 低并发-只读 | 2 | 200 | 100% 读 | **46,264 ± 3,898** | **0.04 ± 0.01** | 0.37 | 100% |
| 低并发-只写 | 2 | 200 | 100% 写 | **240 ± 4** | **8.06 ± 0.14** | 35.03 | 100% |
| 低并发-混合 | 2 | 200 | 70% 读 / 30% 写 | **782 ± 10** | **2.43 ± 0.09** | 20.24 | 100% |
| 中并发-混合 | 5 | 300 | 70% 读 / 30% 写 | **795 ± 5** | **5.78 ± 0.14** | 82.17 | 100% |
| 高并发-混合 | 10 | 500 | 70% 读 / 30% 写 | **786 ± 5** | **11.95 ± 0.15** | 179.62 | 100% |

性能特点：
- 读操作性能较好：只读场景可达 46,000+ OPS，延迟约 0.04ms
- 写操作性能一般：只写场景约 240 OPS，延迟约 8ms（受磁盘 I/O 限制）
- 混合场景稳定：在 70% 读 / 30% 写的混合场景下，吞吐量约 780-800 OPS，延迟随并发增加而上升
- 可靠性较高：所有测试场景成功率均为 100%

#### Redis 性能测试结果

注意：Redis 测试需要编译时启用 `-DENABLE_REDIS` 选项，并确保 Redis 服务运行中。

| 存储类型 | 预期吞吐量 (OPS) | 预期平均延迟 (ms) | 预期 P99延迟 (ms) | 说明 |
|---------|----------------|------------------|------------------|------|
| **Redis** | 6,900-7,000 | 0.3-1.2 | 7-30 | 内存数据库，高性能（需启用编译选项） |

性能对比：
- Redis 在混合读写场景下的吞吐量约为 SQLite 的 8-9 倍
- Redis 的平均延迟约为 SQLite 的 1/5 - 1/10
- SQLite 的优势在于无需额外服务，数据直接持久化到磁盘，部署简单

### 复现测试

#### 1. 存储后端性能测试

**运行存储后端压测**：
```bash
cd mqclient
make storage_benchmark_test
./storage_benchmark_test -r 3  # 运行3次取平均值
```

**查看详细报告**：
- 文本报告：`storage_comparison_report.txt`
- CSV 数据：`storage_comparison_data.csv`

**测试参数说明**：
- `-r, --runs N`: 运行次数（默认：3）
- `-w, --warmup N`: 预热操作数（默认：100）
- `-s, --sqlite PATH`: SQLite 数据库路径
- `--redis CONN`: Redis 连接字符串（格式：host:port:db）

#### 2. 消息队列系统 QPS 测试（实验性）

**编译MQ QPS测试工具**：
```bash
cd mqclient
make mq_qps_test
```

**运行MQ QPS测试**（需要先启动服务器）：
```bash
# 启动服务器（另一个终端）
cd mqserver
./mq_server

# 运行QPS测试
cd ../mqclient
./mq_qps_test --publish-threads 10 --consume-threads 10 -m 1000 -r 3
```

**测试参数说明**：
- `-h, --host HOST`: 服务器地址（默认：127.0.0.1）
- `-p, --port PORT`: 服务器端口（默认：8889）
- `--publish-threads N`: 发布线程数（默认：10）
- `--consume-threads N`: 消费线程数（默认：10）
- `-m, --messages N`: 每线程消息数（默认：1000）
- `-s, --size N`: 消息大小/字节（默认：100）
- `-d, --durable`: 启用持久化
- `-r, --runs N`: 运行次数（默认：3）
- `-f, --file FILE`: 报告文件路径（默认：mq_qps_report.txt）

### 测试数据参考价值

storage_benchmark_test 用于存储后端选型和性能瓶颈分析，不能代表系统QPS。mq_qps_test 用于系统QPS评估和性能基准测试，需要服务器运行。

建议：
- 评估系统QPS使用 mq_qps_test
- 存储后端选型使用 storage_benchmark_test
- 性能优化时两个工具配合使用

注意：性能数据会因硬件配置、系统负载、数据大小等因素有所差异，以上数据仅供参考。

---

## 存储后端

### 多态存储设计

项目采用多态设计模式，支持两种存储后端：

#### SQLite（默认）

- 文件数据库：数据直接持久化到磁盘
- 可靠性高：崩溃恢复能力强
- 无需额外服务：部署简单
- 适合场景：单机部署、数据可靠性要求高

**使用方式**：
```cpp
// 默认使用 SQLite
MQ::Server server(8889, "./data/");
```

#### Redis（可选）

- 内存数据库：性能较高
- 高并发：支持分布式
- 适合场景：高并发场景、性能优先

**启用方式**：

1. **安装依赖**：
```bash
sudo apt-get install libhiredis-dev  # Ubuntu/Debian
sudo yum install hiredis-devel        # CentOS/RHEL
```

2. **修改代码**（`mqserver/mq_server.cc`）：
```cpp
// 使用 Redis
MQ::Server server(8889, "./data/", 
                  MQ::StorageType::REDIS, 
                  "127.0.0.1:6379:0");
```

3. **编译时启用**（在 `mqserver/makefile` 中添加）：
```makefile
-DENABLE_REDIS -lhiredis
```

### 存储后端对比

| 特性 | SQLite | Redis |
|------|--------|-------|
| 持久化 | 同步持久化 | 异步持久化 |
| 性能 | 中等（220-740 OPS） | 高（6,900-7,000 OPS） |
| 部署 | 简单（单文件） | 需要额外服务 |
| 适用场景 | 单机、可靠性优先 | 高并发、性能优先 |

---

## 使用示例

### 1. 发布消息

```cpp
#include "mq_connection.hpp"

int main() {
    // 创建异步工作线程
    MQ::AsyncWorker::ptr awp = std::make_shared<MQ::AsyncWorker>();
    
    // 创建连接
    MQ::Connection::ptr conn = std::make_shared<MQ::Connection>("127.0.0.1", 8889, awp);
    
    // 打开通道
    MQ::Channel::ptr channel = conn->openChannel();
    
    // 声明交换机和队列
    google::protobuf::Map<std::string, std::string> tmp_map;
    channel->declareExchange("my_exchange", MQ::ExchangeType::DIRECT, true, false, tmp_map);
    channel->declareQueue("my_queue", true, false, false, tmp_map);
    channel->queueBind("my_exchange", "my_queue", "routing_key");
    
    // 发布消息
    MQ::BasicProperties bp;
    bp.set_id(MQ::UUIDHelper::uuid());
    bp.set_delivery_mode(MQ::DeliveryMode::DURABLE);
    bp.set_routing_key("routing_key");
    std::string message = "Hello, RabbitMQ-Lite!";
    channel->basicPublish("my_exchange", &bp, message);
    
    return 0;
}
```

### 2. 消费消息

```cpp
#include "mq_connection.hpp"

void messageCallback(const std::string &consumer_tag, 
                    const MQ::BasicProperties *bp, 
                    const std::string &body) {
    std::cout << "收到消息: " << body << std::endl;
}

int main() {
    // 创建异步工作线程
    MQ::AsyncWorker::ptr awp = std::make_shared<MQ::AsyncWorker>();
    
    // 创建连接
    MQ::Connection::ptr conn = std::make_shared<MQ::Connection>("127.0.0.1", 8889, awp);
    
    // 打开通道
    MQ::Channel::ptr channel = conn->openChannel();
    
    // 声明队列
    google::protobuf::Map<std::string, std::string> tmp_map;
    channel->declareQueue("my_queue", true, false, false, tmp_map);
    
    // 消费消息
    channel->basicConsume("consumer_tag", "my_queue", false, messageCallback);
    
    // 保持运行
    std::this_thread::sleep_for(std::chrono::seconds(10));
    
    return 0;
}
```

### 3. 存储后端性能测试

```bash
# 编译压测工具
cd mqclient
make storage_benchmark_test

# 运行测试（SQLite）
./storage_benchmark_test -r 3

# 编译支持 Redis 的版本
make storage_benchmark_test_redis

# 运行完整对比测试
./storage_benchmark_test -r 3

# 查看报告
cat storage_comparison_report.txt
cat storage_comparison_data.csv
```

---

## 编译说明

### 服务器编译

```bash
cd mqserver
make
```

**编译选项**（可选）：
- 启用 Redis：在 `makefile` 中添加 `-DENABLE_REDIS -lhiredis`

### 客户端编译

```bash
cd mqclient
make
```

**编译目标**：
- `public_client`: 消息发布客户端
- `consume_client`: 消息消费客户端
- `storage_benchmark_test`: 存储后端性能测试工具

### 清理编译文件

```bash
make clean
```

---

## 常见问题

### Q1: 如何启用 Redis 支持？

参考存储后端章节，需要：
1. 安装 `libhiredis-dev`
2. 修改 `mq_server.cc` 使用 Redis 构造函数
3. 编译时添加 `-DENABLE_REDIS -lhiredis`

### Q2: 性能如何优化？

- 使用 Redis 存储后端（混合读写场景性能提升约 8-9 倍）
- 读操作性能较好（SQLite 可达 46,000+ OPS）
- 写操作受磁盘 I/O 限制，建议使用 Redis 或 SSD 存储
- 根据实际场景调整读写比例，读多写少场景性能更优
- 增加消费者线程数可提升并发处理能力

### Q3: 支持哪些操作系统？

目前主要支持 Linux 系统（Ubuntu、CentOS 等），Windows 需要修改网络库。

### Q4: 如何查看日志？

日志通过 `mq_logger.hpp` 输出，支持 INFO、WARN、ERROR 级别。

### Q5: 数据如何持久化？

- SQLite：自动持久化到文件
- Redis：需要配置 RDB/AOF 持久化策略

---
