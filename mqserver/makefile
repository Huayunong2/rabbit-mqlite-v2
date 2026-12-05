CXXFLAGS ?= -O2 -g
CPPFLAGS += -I../mqthird
LDLIBS += -L../mqthird/lib -lmuduo_net -lmuduo_base -lprotobuf -lsqlite3 -lz -pthread
ifeq ($(ENABLE_REDIS),1)
CPPFLAGS += -DENABLE_REDIS
LDLIBS += -lhiredis
endif

SOURCES := mq_server.cc ../mqcommon/mq_msg.pb.cc ../mqcommon/mq_proto.pb.cc ../mqthird/muduo/protoc/codec.cc
HEADERS := $(wildcard *.hpp ../mqcommon/*.hpp ../mqcommon/*.pb.h)
MUDUO := ../mqthird/lib/libmuduo_net.a ../mqthird/lib/libmuduo_base.a

mq_server: $(SOURCES) $(HEADERS) $(MUDUO)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++14 -pthread $(LDFLAGS) -o $@ $(SOURCES) $(LDLIBS)

.PHONY: clean
clean:
	rm -f mq_server
