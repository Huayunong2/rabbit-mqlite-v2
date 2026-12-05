.PHONY: all muduo test clean proto
all: muduo
	$(MAKE) -C mqserver
	$(MAKE) -C mqclient

muduo:
	$(MAKE) -C mqthird/muduo

test: all
	$(MAKE) -C tests test

proto:
	protoc -I mqcommon --cpp_out=mqcommon mqcommon/mq_msg.proto mqcommon/mq_proto.proto

clean:
	$(MAKE) -C tests clean
	$(MAKE) -C mqserver clean
	$(MAKE) -C mqclient clean
	$(MAKE) -C mqthird/muduo clean
