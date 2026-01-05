# Muduo 库编译 Makefile
# 编译 muduo 库到 ../lib 目录

CXX = g++
CXXFLAGS = -std=c++14 -O2 -Wall -Wextra -pthread
# muduo 使用 muduo/base/ 和 muduo/net/ 路径，所以需要从父目录包含
INCLUDES = -I..

# 源文件（排除测试文件和不存在的文件）
BASE_SRCS = $(wildcard base/*.cc)
NET_SRCS = $(filter-out %/tests/%, $(wildcard net/*.cc net/http/*.cc net/inspect/*.cc net/poller/*.cc))
# 排除不存在的文件
NET_SRCS := $(filter-out net/boilerplate.cc, $(NET_SRCS))
PROTOC_SRCS = $(wildcard protoc/*.cc)

# 目标文件
BASE_OBJS = $(BASE_SRCS:.cc=.o)
NET_OBJS = $(NET_SRCS:.cc=.o)
PROTOC_OBJS = $(PROTOC_SRCS:.cc=.o)

# 静态库
LIBDIR = ../lib
LIB_BASE = $(LIBDIR)/libmuduo_base.a
LIB_NET = $(LIBDIR)/libmuduo_net.a

.PHONY: all clean

all: $(LIB_BASE) $(LIB_NET)

$(LIB_BASE): $(BASE_OBJS)
	@mkdir -p $(LIBDIR)
	ar rcs $@ $^
	@echo "Built $@"

$(LIB_NET): $(NET_OBJS) $(BASE_OBJS)
	@mkdir -p $(LIBDIR)
	ar rcs $@ $(NET_OBJS)
	@echo "Built $@"

# 编译规则
%.o: %.cc
	$(CXX) $(CXXFLAGS) $(INCLUDES) -c $< -o $@

clean:
	rm -f $(BASE_OBJS) $(NET_OBJS) $(PROTOC_OBJS)
	rm -f $(LIB_BASE) $(LIB_NET)

