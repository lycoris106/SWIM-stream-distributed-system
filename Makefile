COMPILERFLAGS = -g -Wall -Wextra -Wno-sign-compare -Wno-deprecated-declarations -Wno-unused-parameter -std=c++17 -I/opt/homebrew/include -I/opt/homebrew/opt/openssl/include

LINKLIBS = -L/opt/homebrew/lib -L/opt/homebrew/opt/openssl/lib -lboost_system -lboost_serialization -lssl -lcrypto

.PHONY: all clean


# all: obj DFSClient DFSServer
all: obj ServiceManager op_split op_appendx op_counter op_app1_1 op_app1_2 op_app2_1 op_app2_2 DFSClientMain

ServiceManager: obj/ServiceManager.o obj/StormMaster.o obj/StormWorker.o obj/DFSClient.o obj/DFSServer.o obj/SWIM_server.o obj/ClientSession_common.o obj/ClientSession_write.o obj/ClientSession_read.o obj/ClientSession_merge.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

StormMaster: obj/StormMaster.o obj/DFSServer.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

StormWorker: obj/StormWorker.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

op_split: src/op_split.cpp
	$(CXX) src/op_split.cpp -o $@

op_appendx: src/op_appendx.cpp
	$(CXX) src/op_appendx.cpp -o $@

op_counter: src/op_counter.cpp
	$(CXX) src/op_counter.cpp -o $@	

op_app1_1: src/op_app1_1.cpp
	$(CXX) src/op_app1_1.cpp -o $@

op_app1_2: src/op_app1_2.cpp
	$(CXX) src/op_app1_2.cpp -o $@

op_app2_1: src/op_app2_1.cpp
	$(CXX) src/op_app2_1.cpp -o $@

op_app2_2: src/op_app2_2.cpp
	$(CXX) src/op_app2_2.cpp -o $@

server: obj/server.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

client: obj/client.o obj/util_function.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

generate_log: obj/generate_logfiles.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

unit_test: obj/unit_test.o obj/util_function.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

SWIM_server: obj/SWIM_server.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

SWIM_server_test: obj/SWIM_server_test.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

# DFSClient: obj/DFSClient.o
# 	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

DFSClientMain: obj/DFSClient.o obj/DFSClientMain.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

DFSServer: obj/DFSServer.o obj/SWIM_server.o obj/ClientSession_common.o obj/ClientSession_write.o obj/ClientSession_read.o obj/ClientSession_merge.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

clean:
	$(RM) obj/*.o DFSClient DFSServer StormMaster StormWorker ServiceManager op_split op_appendx op_counter op_app1_1 op_app1_2 op_app2_1 op_app2_2 DFSClientMain

obj/%.o: src/%.cpp
	$(CXX) $(COMPILERFLAGS) -c -o $@ $<

obj/client.o: src/client.cpp src/util_function.h
obj/server.o: src/server.cpp src/util_function.h
obj/util_function.o: src/util_function.cpp src/util_function.h
obj/SWIM_server.o: src/SWIM_server.cpp src/SWIM_server.hpp
obj/ClientSession_common.o: src/ClientSession_common.cpp src/ClientSession.hpp src/DFSCommon.hpp src/DFSMessage.hpp src/MessageDispatcher.hpp
obj/ClientSession_write.o: src/ClientSession_write.cpp src/ClientSession.hpp src/DFSCommon.hpp src/DFSMessage.hpp src/MessageDispatcher.hpp
obj/ClientSession_read.o: src/ClientSession_read.cpp src/ClientSession.hpp src/DFSCommon.hpp src/DFSMessage.hpp src/MessageDispatcher.hpp
obj/ClientSession_merge.o: src/ClientSession_merge.cpp src/ClientSession.hpp src/DFSCommon.hpp src/DFSMessage.hpp src/MessageDispatcher.hpp
obj/DFSClient.o: src/DFSClient.cpp src/DFSClient.hpp src/DFSCommon.hpp src/DFSMessage.hpp src/MessageDispatcher.hpp
obj/DFSServer.o: src/DFSServer.cpp src/DFSServer.hpp src/SWIM_server.hpp src/DFSCommon.hpp src/DFSMessage.hpp src/MessageDispatcher.hpp src/ClientSession.hpp
obj/StormMaster.o: src/StormMaster.cpp src/StormMaster.hpp src/StormMessage.hpp src/DFSServer.hpp
obj/StormWorker.o: src/StormWorker.cpp src/StormWorker.hpp src/StormMessage.hpp 
obj/ServerManager.o: src/ServerManager.cpp
obj/DFSClientMain.o: src/DFSClientMain.cpp src/DFSClient.hpp src/DFSCommon.hpp src/DFSMessage.hpp src/MessageDispatcher.hpp

obj:
	mkdir -p obj
