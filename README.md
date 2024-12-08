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

## Prerequisites
- C++ compiler
- Install the Boost library

## Structure
- `ServiceManager.cpp`: runs either `DFSServer.cpp`, `StormMaster.cpp`, or `StormWorker`. Swim detector object used in each one.
- `DFSClientMain.cpp`: runs the DFSClient to create/get files from/to HyDFS.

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

3. Run HyDFS server on each machine and join (except machine01)
```
$ ./ServiceManager DFSServer
$ join
```

4. Run hydfs client on any machine of your choice to create files on HyDFS
```
$ ./DFSClientMain
Enter command: create input1 input2.dfs
```

5. Storm Master commands (other commands same as mp3)
```
$ storm <op1> <state1> <op2> <state2> <src_file> <dst_file> <num_tasks>
```

6. Run hydfs client to get file from hydfs


