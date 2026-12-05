# RabbitMQ-Lite-V2

一个用 C++14 写的单机消息队列。网络层使用 Muduo，协议使用 Protobuf，支持 DIRECT、FANOUT、TOPIC 三种交换机。它参考了 RabbitMQ 的交换机、队列和确认机制，不兼容 AMQP 协议。

## 编译与运行

以 Ubuntu 24.04 为例：

```bash
sudo apt install build-essential libboost-dev libprotobuf-dev protobuf-compiler libsqlite3-dev zlib1g-dev python3
git clone https://github.com/Huayunong2/rabbit-mqlite-v2.git
cd rabbit-mqlite-v2
make -j4
```

Muduo 静态库在本机从源码构建。仓库中的 Protobuf 代码由 3.21 系列的 `protoc` 生成；更换 Protobuf 版本时，使用同一套编译器和运行库，先执行 `make proto`。

```bash
./mqserver/mq_server                         # 默认 127.0.0.1:8889，数据存到 ./data
./mqserver/mq_server 18889 ./data-test        # 单独端口和数据目录
```

默认端口启动后，在另一个终端依次运行：

```bash
./mqclient/public_client                     # 创建 example_queue 并发布 10 条消息
./mqclient/consume_client example_queue      # 后订阅，收到消息后逐条确认
```

服务默认只监听回环地址。可用第三个参数指定其他 IPv4 地址。程序没有认证和 TLS，不应直接暴露在公网。

## 消息怎样流转

1. 发布请求按交换机和路由键找到目标队列，先完成入队，再返回发布结果。无匹配队列或部分队列入队失败会返回失败；已经成功入队的队列不回滚。相同 ID 的消息还在同一队列中时，拒绝重复入队。
2. 有消息入队或有消费者完成订阅时，服务端尝试投递。每个队列最多挂一个待执行的投递任务，一轮最多投递 64 条。手动确认消费者最多同时持有 64 条未确认消息，额度用完后等 ACK 再继续。客户端在发送订阅请求前先登记回调。
3. 投递时，消息从待投递队列移到该订阅的待确认集合。只有持有本次投递编号的订阅可以确认。ACK 超时、取消订阅、关闭信道或断开时，未确认消息回到队列。重投保留消息 ID，但会换一个投递编号；消费者应按消息 ID 做业务去重。自动确认只表示服务端提交了发送，不保证客户端执行过回调。
4. 客户端的网络回调和业务回调分开执行。同步请求超时或连接已断开会返回失败。超时不一定代表服务端没执行，重试前要考虑重复。

## 限额与队列状态

声明队列时可在 `args` 中指定：

| 参数 | 默认值 | 说明 |
| --- | ---: | --- |
| `max_messages` | 16,384 | 待投递、写入中和待 ACK 的消息总数 |
| `max_bytes` | 64 MiB | 上述消息的正文总字节数，不是进程 RSS |
| `ack_timeout_ms` | 30,000 | 手动确认的截止时间，最小 50 ms；重投由定时检查触发 |
| `max_attempts` | 5 | 普通消息最多允许的失败次数，取 1 至 100；达到上限转死信 |

限额在创建队列时生效，改参数不覆盖已存在的队列。单条正文不超过 4 MiB。空正文也占一条额度，重投不重复计费，成功确认后才释放。客户端太慢时，连接的待发送数据达到约 8 MiB 会暂缓继续投递。

`./mqclient/mq_stats example_queue` 显示待投递、待确认、写入中、已占用正文和累计重入队次数。需要区分队列满、无路由、重复 ID、存储繁忙或失败时，使用 `publishStatus`；跨多队列发布只部分成功时返回 `RESULT_PARTIAL`，不会回滚已成功的队列。手动确认使用 `basicAck(*props)` 或 `ackStatus(id, delivery_tag)`。旧客户端只传消息 ID，升级服务端后必须重新编译客户端才能手动确认。

## 重试和死信

普通投递超时、消费者断连或取消未确认投递时计一次失败；业务也可以调用 `rejectStatus(*props)` 主动拒绝并重试，或者传 `false` 直接转死信。重试排到普通队列末尾。死信保留原消息 ID、正文、失败次数与最后一次失败原因，不会再投给普通订阅。

死信仍计入源队列的条数和字节额度，确认后才释放。可以在 `mq_stats` 中看待处理数量；`consume_client example_queue --dead` 只查看，不确认，确认清理需明确使用 `--ack-dead`。程序里可用 `consumeDeadLetters` 订阅，健康消息与死信各走自己的投递视图。

## 存储

默认用 SQLite 存储交换机、队列和绑定信息。可选的 Redis 后端替换的是这些元数据，不替换消息正文文件。启用 Redis 需要 `libhiredis-dev`，可用 `make clean && make ENABLE_REDIS=1` 编译，再使用带 `StorageType::REDIS` 的服务端构造函数。

持久化队列中的持久化消息写入队列自己的 `.mqd` 文件，消息文件的写入与确认交给有界的后台线程，同一轮的多条写入可合并同步；发布或确认仍然要等同步成功才返回。元数据操作仍在服务端循环中执行。进程重启时只恢复有效记录。整理文件时先写临时文件，再替换原文件。本地消息文件仍沿用原格式，不保证跨架构迁移。持久化死信和失败次数随原消息恢复。源消息和状态写在同一个文件里，死信状态没同步成功就不会移出原状态。升级能读取旧文件；生成新的状态记录后，不能用旧版服务端直接打开该文件，降级前应准备备份。此版本验证的是进程退出和重启，不等同于断电恢复认证。独占队列、自动删除、集群复制没有作为交付保证。

## 测试

```bash
make test
```

测试使用独立的临时目录及 TCP 回环端口，不接触默认数据目录。覆盖先发布后订阅、投递额度、确认归属、断连与取消订阅重投、写入失败、限额和超时重投，以及重启后只恢复未确认的持久化消息。测试还会卡住持久化同步，验证内存队列仍可完成发布。死信、故障回滚和文件整理的验收步骤见[单机验收](docs/acceptance.md)。

```bash
./mqclient/mq_qps_test --publish-threads 4 --consume-threads 4 -m 1000 -s 100 -r 5
```

压测输出 CSV，按消息 ID 统计发布接受、唯一送达和 ACK 成功，分别给出三个阶段的 P99。加 `--durable` 单独测持久化。指标定义和实测数据见[本轮压测](docs/queue-limits-benchmark.md)与[上一版压测](docs/benchmark-linux.md)。`storage_benchmark_test` 直接测数据库，不经过 MQ 协议，不能拿它的 OPS 当消息吞吐量。
