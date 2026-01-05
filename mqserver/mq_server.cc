#include "mq_broker.hpp"

int main()
{
    // 默认使用 SQLite 存储后端
    MQ::Server server(8889, "./data/");
    
    // Redis
    // MQ::Server server(8889, "./data/", 
    //                   MQ::StorageType::REDIS, 
    //                   "127.0.0.1:6379:0");
    
    server.start();
    return 0;
}