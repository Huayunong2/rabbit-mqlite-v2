#ifndef __M_LOG_H__
#define __M_LOG_H__
#include <cstdio>
#include <ctime>

// 需要排查投递细节时，可在编译时设置 -DMQ_LOG_LEVEL=0。
#define DBG_LEVEL 0
#define INF_LEVEL 1
#define ERR_LEVEL 2
#ifndef MQ_LOG_LEVEL
#define MQ_LOG_LEVEL ERR_LEVEL
#endif

#define LOG(level_str, level, format, ...)                                       \
    do                                                                         \
    {                                                                          \
        if ((level) >= MQ_LOG_LEVEL)                                           \
        {                                                                      \
            const std::time_t now = std::time(nullptr);                         \
            std::tm ts{};                                                      \
            ::localtime_r(&now, &ts);                                           \
            char clock[16]{};                                                  \
            std::strftime(clock, sizeof(clock), "%H:%M:%S", &ts);               \
            std::fprintf(stderr, "[%s][%s][%s:%d] " format "\n",                \
                         level_str, clock, __FILE__, __LINE__, ##__VA_ARGS__);   \
        }                                                                      \
    } while (false)

#define DLOG(format, ...) LOG("DEBUG", DBG_LEVEL, format, ##__VA_ARGS__)
#define ILOG(format, ...) LOG("INFO", INF_LEVEL, format, ##__VA_ARGS__)
#define ELOG(format, ...) LOG("ERR", ERR_LEVEL, format, ##__VA_ARGS__)
#endif
