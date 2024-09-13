COMPILERFLAGS = -g -Wall -Wextra -Wno-sign-compare

CLIENTOBJECTS = obj/client.o obj/util_function.o
SERVEROBJECTS = obj/server.o

LINKLIBS = -lboost_system

.PHONY: all clean

all: obj server client generate_log

server: $(SERVEROBJECTS)
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

client: $(CLIENTOBJECTS)
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

generate_log: obj/generate_logfiles.o
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

clean:
	$(RM) obj/*.o server client util_function generate_log

obj/%.o: src/%.cpp
	$(CXX) $(COMPILERFLAGS) -c -o $@ $<
obj:
	mkdir -p obj