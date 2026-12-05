CXXFLAGS ?= -O2 -g
CPPFLAGS += -I../mqthird
MUDUO := ../mqthird/lib/libmuduo_net.a ../mqthird/lib/libmuduo_base.a
MQ_SRCS := ../mqcommon/mq_msg.pb.cc ../mqcommon/mq_proto.pb.cc ../mqthird/muduo/protoc/codec.cc
MQ_HDRS := $(wildcard *.hpp ../mqcommon/*.hpp ../mqcommon/*.pb.h)
MQ_LDLIBS := -L../mqthird/lib -lmuduo_net -lmuduo_base -lprotobuf -lz -pthread
CLIENTS := public_client consume_client mq_qps_test mq_stats

.PHONY: all clean
all: $(CLIENTS) storage_benchmark_test

$(CLIENTS): %: %.cc $(MQ_SRCS) $(MQ_HDRS) $(MUDUO)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++14 -pthread $(LDFLAGS) -o $@ $< $(MQ_SRCS) $(MQ_LDLIBS)

storage_benchmark_test: storage_benchmark_test.cc ../mqcommon/mq_helper.hpp
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++14 -pthread $(LDFLAGS) -o $@ $< -lsqlite3

storage_benchmark_test_redis: storage_benchmark_test.cc ../mqcommon/mq_helper.hpp
	$(CXX) $(CPPFLAGS) -DENABLE_REDIS $(CXXFLAGS) -std=c++14 -pthread $(LDFLAGS) -o $@ $< -lsqlite3 -lhiredis

clean:
	rm -f $(CLIENTS) storage_benchmark_test storage_benchmark_test_redis
