COMPILERFLAGS = -g -Wall -Wextra -Wno-sign-compare

CLIENTOBJECTS = obj/client.o
SERVEROBJECTS = obj/server.o

LINKLIBS = -lboost_system

.PHONY: all clean

all: obj server client

server: $(SERVEROBJECTS)
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

client: $(CLIENTOBJECTS)
	$(CXX) $(COMPILERFLAGS) $^ -o $@ $(LINKLIBS)

clean:
	$(RM) obj/*.o server client

obj/%.o: src/%.cpp
	$(CXX) $(COMPILERFLAGS) -c -o $@ $<
obj:
	mkdir -p obj