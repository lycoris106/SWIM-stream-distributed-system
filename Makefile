COMPILERFLAGS = -g -Wall -Wextra -Wno-sign-compare

LINKLIBS = -lboost_system -lboost_serialization

.PHONY: all clean

# all: obj server client SWIM_server
all: obj SWIM_server

mp2_test: obj SWIM_server_test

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

clean:
	$(RM) obj/*.o server client util_function generate_log unit_test SWIM_server SWIM_server_test

obj/%.o: src/%.cpp
	$(CXX) $(COMPILERFLAGS) -c -o $@ $<

obj/client.o: src/client.cpp src/util_function.h
obj/server.o: src/server.cpp src/util_function.h
obj/util_function.o: src/util_function.cpp src/util_function.h

obj:
	mkdir -p obj
