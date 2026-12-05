#include "mq_connection.hpp"
#include <muduo/base/Logging.h>
#include <algorithm>
#include <atomic>
#include <cmath>
#include <iomanip>
#include <numeric>
#include <thread>

namespace
{
using Clock = std::chrono::steady_clock;
using Point = Clock::time_point;
using namespace MQ;

struct Config
{
    std::string host = "127.0.0.1";
    int port = 8889, publishers = 4, consumers = 4, messages = 1000, size = 100, runs = 3;
    bool durable = false;
};

struct Result
{
    Point start{}, published{}, received{}, acked{};
    bool accepted = false;
};

Config parse(int argc, char **argv)
{
    Config c;
    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        if (arg == "-d" || arg == "--durable")
        {
            c.durable = true;
            continue;
        }
        if (i + 1 == argc)
            throw std::invalid_argument("缺少参数: " + arg);
        std::string value = argv[++i];
        if (arg == "-h" || arg == "--host")
        {
            c.host = value;
            continue;
        }
        size_t end = 0;
        int n = std::stoi(value, &end);
        if (end != value.size() || n < 1)
            throw std::invalid_argument("参数无效: " + arg);
        if (arg == "-p" || arg == "--port") c.port = n;
        else if (arg == "--publish-threads") c.publishers = n;
        else if (arg == "--consume-threads") c.consumers = n;
        else if (arg == "-m" || arg == "--messages") c.messages = n;
        else if (arg == "-s" || arg == "--size") c.size = n;
        else if (arg == "-r" || arg == "--runs") c.runs = n;
        else throw std::invalid_argument("未知参数: " + arg);
    }
    if (c.port > 65535 || c.publishers > 64 || c.consumers > 64 ||
        c.messages > 1000000 / c.publishers || c.size > 1024 * 1024 || c.runs > 100)
        throw std::invalid_argument("参数超出测试范围");
    return c;
}

Channel::ptr open(Connection &conn)
{
    auto ch = conn.openChannel();
    if (!ch)
        throw std::runtime_error("打开信道失败");
    return ch;
}

double ms(Point end, Point begin)
{
    return std::chrono::duration<double, std::milli>(end - begin).count();
}

double p99(std::vector<double> values)
{
    if (values.empty())
        return 0;
    const auto offset = static_cast<size_t>(std::ceil(values.size() * 0.99)) - 1;
    std::nth_element(values.begin(), values.begin() + offset, values.end());
    return values[offset];
}

bool run(const Config &c, int sample)
{
    const auto name = "bench-" + UUIDHelper::uuid();
    const auto total = static_cast<size_t>(c.publishers * c.messages);
    const std::string body(c.size, 'x');

    struct Shared
    {
        std::mutex mutex;
        std::condition_variable cv;
        std::vector<Result> rows;
        size_t acknowledgements = 0, duplicates = 0, invalid = 0, rejected_acks = 0;
    };
    auto shared = std::make_shared<Shared>();
    shared->rows.resize(total);

    auto setup_worker = std::make_shared<AsyncWorker>();
    Connection setup(c.host, c.port, setup_worker);
    auto admin = open(setup);
    google::protobuf::Map<std::string, std::string> args;
    if (!admin->declareExchange(name, DIRECT, c.durable, false, args) ||
        !admin->declareQueue(name, c.durable, false, false, args) ||
        !admin->queueBind(name, name, "data"))
        throw std::runtime_error("创建压测队列失败");

    using Conn = std::unique_ptr<Connection>;
    std::vector<Conn> conns;
    std::vector<Channel::ptr> producers, subscribers;
    // 每个消费者有自己的回调线程，回调内同步等 ACK 不阻塞其它消费者。
    for (int i = 0; i < c.consumers; ++i)
    {
        conns.emplace_back(new Connection(c.host, c.port, std::make_shared<AsyncWorker>()));
        auto ch = open(*conns.back());
        std::weak_ptr<Channel> weak = ch;
        if (!ch->basicConsume("consumer-" + std::to_string(i), name, false,
                [shared, weak, body](const std::string &, const BasicProperties *props, const std::string &data) {
                    const auto now = Clock::now();
                    size_t id = 0, end = 0;
                    bool valid = data == body;
                    try { id = std::stoull(props->id(), &end); }
                    catch (...) { valid = false; }
                    {
                        std::lock_guard<std::mutex> lock(shared->mutex);
                        if (!valid || end != props->id().size() || id >= shared->rows.size() ||
                            shared->rows[id].start == Point{})
                        {
                            ++shared->invalid;
                            return;
                        }
                        auto &slot = shared->rows[id];
                        if (slot.received != Point{})
                        {
                            ++shared->duplicates;
                            return;
                        }
                        slot.received = now;
                    }
                    auto channel = weak.lock();
                    const bool ok = channel && channel->basicAck(props->id());
                    const auto ack_time = Clock::now();
                    std::lock_guard<std::mutex> lock(shared->mutex);
                    if (ok)
                    {
                        shared->rows[id].acked = ack_time;
                        ++shared->acknowledgements;
                    }
                    else
                        ++shared->rejected_acks;
                    shared->cv.notify_all();
                }))
            throw std::runtime_error("压测消费者订阅失败");
        subscribers.push_back(ch);
    }
    for (int i = 0; i < c.publishers; ++i)
    {
        conns.emplace_back(new Connection(c.host, c.port, setup_worker));
        producers.push_back(open(*conns.back()));
    }

    std::atomic<bool> go{false};
    std::vector<std::thread> threads;
    for (int p = 0; p < c.publishers; ++p)
        threads.emplace_back([&, p] {
            while (!go.load(std::memory_order_acquire))
                std::this_thread::yield();
            for (int i = 0; i < c.messages; ++i)
            {
                const size_t id = static_cast<size_t>(p * c.messages + i);
                BasicProperties props;
                props.set_routing_key("data");
                props.set_id(std::to_string(id));
                props.set_delivery_mode(c.durable ? DURABLE : UNDURABLE);
                {
                    std::lock_guard<std::mutex> lock(shared->mutex);
                    shared->rows[id].start = Clock::now();
                }
                const bool ok = producers[p]->basicPublish(name, &props, body);
                const auto now = Clock::now();
                std::lock_guard<std::mutex> lock(shared->mutex);
                shared->rows[id].published = now;
                shared->rows[id].accepted = ok;
            }
        });
    const auto start = Clock::now();
    go.store(true, std::memory_order_release);
    for (auto &thread : threads)
        thread.join();

    size_t n_pub = 0, n_recv = 0, n_ack = 0, duplicates = 0, invalid = 0, bad_ack = 0;
    double qps = 0;
    std::vector<double> pub, e2e, ack;
    {
        std::unique_lock<std::mutex> lock(shared->mutex);
        shared->cv.wait_for(lock, std::chrono::seconds(5), [&] {
            return shared->acknowledgements == total;
        });
        auto last_ack = start;
        for (const auto &row : shared->rows)
        {
            if (row.accepted)
            {
                ++n_pub;
                pub.push_back(ms(row.published, row.start));
            }
            if (row.received != Point{})
            {
                ++n_recv;
                e2e.push_back(ms(row.received, row.start));
            }
            if (row.acked != Point{})
            {
                ++n_ack;
                last_ack = std::max(last_ack, row.acked);
                ack.push_back(ms(row.acked, row.start));
            }
        }
        if (last_ack > start)
            qps = n_ack * 1000.0 / ms(last_ack, start);
        duplicates = shared->duplicates;
        invalid = shared->invalid;
        bad_ack = shared->rejected_acks;
    }
    for (auto &subscriber : subscribers)
        subscriber->basicCancel();
    admin->deleteQueue(name);
    admin->deleteExchange(name);
    std::cout << sample << ',' << total << ',' << n_pub << ',' << n_recv << ',' << n_ack << ','
              << duplicates << ',' << invalid << ',' << bad_ack << ',' << total - n_ack << ','
              << std::fixed << std::setprecision(3) << qps << ','
              << p99(pub) << ',' << p99(e2e) << ',' << p99(ack) << '\n';
    return n_pub == total && n_recv == total && n_ack == total &&
           duplicates == 0 && invalid == 0 && bad_ack == 0;
}
}

int main(int argc, char **argv)
{
    if (argc == 2 && std::string(argv[1]) == "--help")
    {
        std::cout << "mq_qps_test [-h 地址] [-p 端口] [--publish-threads N] [--consume-threads N]\n"
                     "            [-m 每发布线程消息数] [-s 消息字节数] [-r 轮数] [--durable]\n";
        return 0;
    }
    muduo::Logger::setLogLevel(muduo::Logger::WARN);
    try
    {
        const auto c = parse(argc, argv);
        std::cout << "sample,attempted,accepted,received_unique,acked_unique,duplicate,invalid,ack_failed,"
                     "not_acked,ack_qps,publish_p99_ms,delivery_p99_ms,ack_p99_ms\n";
        bool ok = true;
        for (int i = 1; i <= c.runs; ++i)
            if (!run(c, i))
                ok = false;
        return ok ? 0 : 1;
    }
    catch (const std::exception &e)
    {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
