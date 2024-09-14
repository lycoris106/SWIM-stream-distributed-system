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

4. (for testing) Send the log file to corresponding machines

5. Open server on each machine
```
$ ./server
```
6. Run client
```
$./client [OPTION]... PATTERNS
```


