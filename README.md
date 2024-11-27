# MP1

## Prerequisites
- C++ compiler
- Install the Boost library

## Project Setup

1. Clone the repository:
```
$ git clone https://gitlab.engr.illinois.edu/sianc2/g53.git
$ cd g53
```
2. Run Makefile:
```
$ make
```

3. (for testing) Generate log files and its grep result
```
$ ./generate_log
$ chmod 744 ./generate_truth.sh
$ ./generate_truth.sh
```

4. Move the log file to corresponding machines
```
scp ./vmY.log NetId@fa24-cs425-53YY.cs.illinois.edu:~/g53/log/vmY.log
```

5. Open server on each machine
```
$ ./server
```
6. Run client
```
$./client [OPTION]... PATTERNS
```

# MP2

## Prerequisites
- C++ compiler
- Install the Boost library

## Project Setup

1. Clone the repository:
```
$ git clone https://gitlab.engr.illinois.edu/sianc2/g53.git
$ cd g53
```
2. Run Makefile:
```
$ make
```

3. Open SWIM_server on each machine
```
$ ./SWIM_server
```

4. Command
```
$ join              // current node joins
$ leave             // current node leaves
$ list_mem          // list the membership list for the current node
$ list_suspected    // list the suspected list for the current node
$ enable_sus        // enable suspicion mechanism
$ disable_sus       // disable suspicion mechanism
$ status_sus        // show current status of suspicion
``` 

# MP3

## Prerequisites
- C++ compiler
- Install the Boost library

## Project Setup

1. Clone the repository:
```
$ git clone https://gitlab.engr.illinois.edu/sianc2/g53.git
$ cd g53
```
2. Run Makefile:
```
$ make
```

3. Run HyDFS server on each machine and join
```
$ ./DFSServer
$ join
```

4. Run client on any machine of your choice
```
$ ./DFSClient
```

4. Server commands (swim commands same as mp2)
```
$ list_mem_ids
$ ls <file>
$ store
```

5. Client commands
```
$ create <localfilename> <HyDFSfilename>
$ get <HyDFSfilename> <localfilename>
$ append <localfilename> <HyDFSfilename>
$ getfromreplica <VMname> <HyDFSfilename> <localfilename>
```

# MP4


## Structure
- `ServiceManager.cpp`: runs both `DFSServer.cpp` and `StormMaster.cpp` or either one of them. Same swim detector object used in both
- `DFSClient.cpp`: same as before
- `StormServer.cpp`: run on each machine except machine 06 which runs `StormMaster`


## Implementation Notes
1. Master node (machine06) gets command from stdin, determine stage1 and stage2 servers (TODO)
1. Master node connect to all servers
    - Multiple TCP connections between storm master and servers:
        - two connections between master and each stage-1 server (one for reading stage1 output back to master)
        - one connection between master and each stage-2 server
1. Master node reads a src_file from HyDFS to local (using execl to run DFSClient)

1. Master sends each line to corresponding (hash % 3) stage1 server
    - Server gets the line, ack the master, start processing the line by execl the operation file (e.g. `src/op_split`, `src/op_appendx`, `src/op_counter`)
    - Master gets the ack, continue to send next line
1. After processing each line, server sends zero or more lines back to master
1. While Master are still sending to stage1 servers, it recieves stage1 results from `result_socket`. Upon receiving each result, it sends the result to corresponding stage2 server
1. Stage2 server receives input from master (possibly also recieving stage1 inputs if it's also a stage1 server), then process the line, write to a local dst_file




## Test
- `make`
- VM06: run `./ServiceManager` (this runs both StormMaster and DFSServer)
- All except VM06: run `./ServiceManager DFSServer`
- All except VM06: run `./StormServer`
- Any VM: `./DFSClient`, `create localfile DFSfile`
- VM06: input command `storm <op1_file> <op2_file> <src_file> <dst_file> <num_tasks>` to the running ServiceManager 
    - E.g. `storm op_split op_appendx input output 3`
- Check the local files for stage2 servers for result

### Limitation
- failure detection (TODO)
- `./DFSClient` sometimes freeze or crash when creating/reading files if both StormMaster and DFSServer are running
- bug (of DFS code?) when fetching files, sometimes the file is doubled/tripled
- first stage cannot be aggregate operation
