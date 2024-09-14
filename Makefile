COMPILERFLAGS = -g -Wall -Wextra -Wno-sign-compare

CLIENTOBJECTS = obj/client.o obj/util_function.o
SERVEROBJECTS = obj/server.o

LINKLIBS = -lboost_system

.PHONY: all clean

all: obj server client generate_log unit_test

server: $(SERVEROBJECTS)
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

client: $(CLIENTOBJECTS)
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

generate_log: obj/generate_logfiles.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

unit_test: obj/unit_test.o obj/util_function.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

clean:
	$(RM) obj/*.o server client util_function generate_log unit_test

obj/%.o: src/%.cpp
	$(CXX) $(COMPILERFLAGS) -c -o $@ $<

obj/client.o: src/client.cpp src/util_function.h
obj/server.o: src/server.cpp src/util_function.h
obj/util_function.o: src/util_function.cpp src/util_function.h

obj:
	mkdir -p obj