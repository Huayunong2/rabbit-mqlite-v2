.PHONY:public_client consume_client storage_benchmark_test mq_qps_test
all: public_client consume_client storage_benchmark_test mq_qps_test
public_client:public_client.cc ../mqcommon/mq_msg.pb.cc ../mqcommon/mq_proto.pb.cc ../mqthird/muduo/protoc/codec.cc
	g++ -I../mqthird -L../mqthird/lib -o $@ $^ -std=c++14 -lprotobuf -pthread -lmuduo_net -lmuduo_base -lz

consume_client:consume_client.cc ../mqcommon/mq_msg.pb.cc ../mqcommon/mq_proto.pb.cc ../mqthird/muduo/protoc/codec.cc
	g++ -I../mqthird -L../mqthird/lib -o $@ $^ -std=c++14 -lprotobuf -pthread -lmuduo_net -lmuduo_base -lz

# benchmark_test 已删除，不再编译
# benchmark_test:benchmark_test.cc ../mqcommon/mq_msg.pb.cc ../mqcommon/mq_proto.pb.cc ../mqthird/muduo/protoc/codec.cc
#	g++ -I../mqthird -L../mqthird/lib -o $@ $^ -std=c++14 -lprotobuf -pthread -lmuduo_net -lmuduo_base -lz

# 存储后端压测工具（仅 SQLite）
storage_benchmark_test:storage_benchmark_test.cc
	g++ -I../mqthird -o $@ $^ -std=c++14 -lsqlite3 -pthread

# 存储后端压测工具（支持 Redis，需要编译时启用）
storage_benchmark_test_redis:storage_benchmark_test.cc
	g++ -I../mqthird -DENABLE_REDIS -o storage_benchmark_test $^ -std=c++14 -lsqlite3 -lhiredis -pthread

# MQ系统QPS压测工具（测试完整的消息队列系统性能）
mq_qps_test:mq_qps_test.cc ../mqcommon/mq_msg.pb.cc ../mqcommon/mq_proto.pb.cc ../mqthird/muduo/protoc/codec.cc
	g++ -I../mqthird -L../mqthird/lib -o $@ $^ -std=c++14 -lprotobuf -pthread -lmuduo_net -lmuduo_base -lz

.PHONY:clean
clean:
	rm -rf public_client consume_client storage_benchmark_test mq_qps_test