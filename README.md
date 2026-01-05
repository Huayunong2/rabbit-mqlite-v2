# RabbitMQ-Lite-V2 🚀

<div align="center">

![C++](https://img.shields.io/badge/C++-14-blue.svg)
![License](https://img.shields.io/badge/license-MIT-green.svg)
![Platform](https://img.shields.io/badge/platform-Linux-lightgrey.svg)
![SQLite](https://img.shields.io/badge/SQLite-3-blue.svg)
![Redis](https://img.shields.io/badge/Redis-Optional-red.svg)

**一个轻量级、高性能的消息队列系统实现**

[功能特性](#-功能特性) • [快速开始](#-快速开始) • [性能测试](#-性能测试) • [存储后端](#-存储后端) • [项目结构](#-项目结构)

</div>

---

## 📋 目录

- [项目简介](#-项目简介)
- [功能特性](#-功能特性)
- [技术栈](#-技术栈)
- [快速开始](#-快速开始)
- [项目结构](#-项目结构)
- [性能测试](#-性能测试)
- [存储后端](#-存储后端)
- [使用示例](#-使用示例)
- [编译说明](#-编译说明)
- [常见问题](#-常见问题)

---

## 🎯 项目简介

RabbitMQ-Lite 是一个基于 C++14 实现的轻量级消息队列系统，参考 RabbitMQ 的设计理念，提供了完整的消息队列功能，包括：

- ✅ **交换机（Exchange）管理**：支持多种路由模式
- ✅ **队列（Queue）管理**：消息持久化和非持久化
- ✅ **绑定（Binding）管理**：灵活的队列-交换机绑定
- ✅ **消费者（Consumer）管理**：多消费者负载均衡
- ✅ **多态存储后端**：支持 SQLite 和 Redis 两种存储
- ✅ **高性能**：QPS 可达 18,000+（非持久化）

---

## ✨ 功能特性

### 核心功能

| 功能模块 | 说明 | 状态 |
|---------|------|------|
| 消息发布 | 支持通过交换机发布消息 | ✅ |
| 消息消费 | 支持多消费者并发消费 | ✅ |
| 交换机管理 | 声明、删除、查询交换机 | ✅ |
| 队列管理 | 声明、删除、查询队列 | ✅ |
| 绑定管理 | 队列与交换机的绑定关系 | ✅ |
| 消息持久化 | 支持持久化和非持久化消息 | ✅ |
| 存储后端 | SQLite（默认）/ Redis（可选） | ✅ |

### 技术特性

- 🔒 **线程安全**：多线程并发访问支持
- 🚀 **高性能**：基于 Muduo 网络库，异步非阻塞
- 📦 **协议缓冲**：使用 Protobuf 进行消息序列化
- 🎨 **多态设计**：存储后端可插拔，高内聚低耦合
- 🔧 **易于扩展**：清晰的模块化设计

---

## 🛠 技术栈

- **语言**: C++14
- **网络库**: [Muduo](https://github.com/chenshuo/muduo)
- **序列化**: Protocol Buffers
- **存储**: SQLite3 / Redis (hiredis)
- **测试**: Google Test
- **构建**: Makefile

---

## 🚀 快速开始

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

## 📁 项目结构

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

## 📊 性能测试

### QPS 测试结果

**测试环境**: AMD Ryzen 7 4800H, Linux, C++14, 本地环路 127.0.0.1:8889

| 线程数 | 消息数 | 持久化 | 耗时 | QPS |
|--------|--------|--------|------|-----|
| 10 | 10,000 | ❌ | 0.901s | **11,099.97** |
| 10 | 10,000 | ✅ | 0.870s | **11,987.97** |
| 1,000 | 1,000,000 | ❌ | 53.993s | **18,520.91** |
| 1,000 | 1,000,000 | ✅ | 57.083s | **17,518.31** |

### 存储后端性能对比

使用 `storage_benchmark_test` 工具测试（10线程，1000操作/线程）：

| 存储类型 | 吞吐量 (OPS) | 平均延迟 (ms) | P99延迟 (ms) | 说明 |
|---------|-------------|--------------|-------------|------|
| **SQLite** | 220-740 | 2.5-12.4 | 26-260 | 文件数据库，可靠持久化 |
| **Redis** | 6,900-7,000 | 0.3-1.2 | 7-30 | 内存数据库，高性能 |

> 💡 **详细性能报告**: 运行 `./storage_benchmark_test` 生成 `storage_comparison_report.txt` 和 `storage_comparison_data.csv`

---

## 💾 存储后端

### 多态存储设计

项目采用多态设计模式，支持两种存储后端：

#### SQLite（默认）

- ✅ **文件数据库**：数据直接持久化到磁盘
- ✅ **可靠性高**：崩溃恢复能力强
- ✅ **无需额外服务**：部署简单
- ✅ **适合场景**：单机部署、数据可靠性要求高

**使用方式**：
```cpp
// 默认使用 SQLite
MQ::Server server(8889, "./data/");
```

#### Redis（可选）

- ✅ **内存数据库**：性能极高
- ✅ **高并发**：支持分布式
- ✅ **适合场景**：高并发场景、性能优先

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
| 持久化 | ✅ 同步持久化 | ⚠️ 异步持久化 |
| 性能 | 中等（220-740 OPS） | 高（6,900-7,000 OPS） |
| 部署 | 简单（单文件） | 需要额外服务 |
| 适用场景 | 单机、可靠性优先 | 高并发、性能优先 |

---

## 💡 使用示例

### 1. 发布消息

```cpp
// public_client.cc
#include "mq_connection.hpp"
#include "mq_channel.hpp"

int main() {
    // 连接服务器
    MQ::Connection conn("127.0.0.1", 8889);
    if (!conn.connect()) {
        return -1;
    }
    
    // 创建通道
    MQ::Channel channel(&conn);
    
    // 声明交换机和队列
    channel.declareExchange("my_exchange", "direct");
    channel.declareQueue("my_queue", true);  // true = 持久化
    channel.bindQueue("my_queue", "my_exchange", "routing_key");
    
    // 发布消息
    std::string message = "Hello, RabbitMQ-Lite!";
    channel.publish("my_exchange", "routing_key", message, true);
    
    return 0;
}
```

### 2. 消费消息

```cpp
// consume_client.cc
#include "mq_connection.hpp"
#include "mq_channel.hpp"

void messageCallback(const std::string &message) {
    std::cout << "收到消息: " << message << std::endl;
}

int main() {
    // 连接服务器
    MQ::Connection conn("127.0.0.1", 8889);
    if (!conn.connect()) {
        return -1;
    }
    
    // 创建通道
    MQ::Channel channel(&conn);
    
    // 消费消息
    channel.consume("my_queue", messageCallback);
    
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

## 🔧 编译说明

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

## ❓ 常见问题

### Q1: 如何启用 Redis 支持？

**A**: 参考 [存储后端](#-存储后端) 章节，需要：
1. 安装 `libhiredis-dev`
2. 修改 `mq_server.cc` 使用 Redis 构造函数
3. 编译时添加 `-DENABLE_REDIS -lhiredis`

### Q2: 性能如何优化？

**A**: 
- 使用 Redis 存储后端（性能提升 30+ 倍）
- 消息设置为非持久化（性能提升约 5%）
- 增加消费者线程数

### Q3: 支持哪些操作系统？

**A**: 目前主要支持 Linux 系统（Ubuntu、CentOS 等），Windows 需要修改网络库。

### Q4: 如何查看日志？

**A**: 日志通过 `mq_logger.hpp` 输出，支持 INFO、WARN、ERROR 级别。

### Q5: 数据如何持久化？

**A**: 
- SQLite：自动持久化到文件
- Redis：需要配置 RDB/AOF 持久化策略

---
