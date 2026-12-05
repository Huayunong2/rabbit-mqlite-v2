CXXFLAGS ?= -O2 -g
CPPFLAGS += -I../mqthird
SOURCES := integration.cc ../mqcommon/mq_msg.pb.cc ../mqcommon/mq_proto.pb.cc ../mqthird/muduo/protoc/codec.cc
HEADERS := $(wildcard ../mqclient/*.hpp ../mqcommon/*.hpp ../mqcommon/*.pb.h)
MUDUO := ../mqthird/lib/libmuduo_net.a ../mqthird/lib/libmuduo_base.a
LDLIBS += -L../mqthird/lib -lmuduo_net -lmuduo_base -lprotobuf -lz -pthread

.PHONY: test clean
test: integration storage disk_gate.so
	./storage
	python3 run.py

integration: $(SOURCES) $(HEADERS) $(MUDUO)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++14 -pthread $(LDFLAGS) -o $@ $(SOURCES) $(LDLIBS)

clean:
	rm -f integration storage disk_gate.so

disk_gate.so: disk_gate.c
	$(CC) -std=c11 -Wall -Wextra -fPIC -shared -o $@ $< -ldl

storage: storage.cc ../mqcommon/mq_msg.pb.cc $(HEADERS) $(wildcard ../mqserver/*.hpp)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++14 -pthread $(LDFLAGS) -o $@ $< ../mqcommon/mq_msg.pb.cc -lprotobuf
