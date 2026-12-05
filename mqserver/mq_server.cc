#include "mq_broker.hpp"
#include <arpa/inet.h>
#include <sys/file.h>
#include <iostream>
#include <stdexcept>

namespace
{
class DataLock
{
public:
    explicit DataLock(const std::string &directory)
    {
        if (!MQ::FileHelper::createDirectory(directory))
            throw std::runtime_error("数据目录不可用");
        _fd = ::open((directory + "/.mq.lock").c_str(), O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0640);
        if (_fd < 0)
            throw std::runtime_error("无法打开数据目录锁");
        if (::flock(_fd, LOCK_EX | LOCK_NB) != 0)
        {
            ::close(_fd);
            throw std::runtime_error("数据目录已被其他服务占用");
        }
    }

    ~DataLock() { ::close(_fd); }
    DataLock(const DataLock &) = delete;
    DataLock &operator=(const DataLock &) = delete;

private:
    int _fd;
};
}

int main(int argc, char *argv[])
{
    if (argc > 4 || (argc == 2 && std::string(argv[1]) == "--help"))
    {
        std::cout << "用法: " << argv[0] << " [端口 [数据目录 [监听地址]]]\n";
        return argc > 4 ? 1 : 0;
    }
    try
    {
        size_t end = 0;
        const std::string port_text = argc > 1 ? argv[1] : "8889";
        const int port = std::stoi(port_text, &end);
        const std::string directory = argc > 2 ? argv[2] : "./data";
        const std::string address = argc > 3 ? argv[3] : "127.0.0.1";
        in_addr ip{};
        if (end != port_text.size() || port <= 0 || port > 65535 ||
            directory.empty() || inet_pton(AF_INET, address.c_str(), &ip) != 1)
            throw std::invalid_argument("端口、数据目录或监听地址无效");
        DataLock lock(directory);
        MQ::Server server(port, directory, address);
        server.start();
    }
    catch (const std::exception &e)
    {
        std::cerr << e.what() << '\n';
        return 1;
    }
    return 0;
}
