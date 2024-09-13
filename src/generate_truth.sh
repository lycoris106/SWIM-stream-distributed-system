#!/bin/bash

sequence="INFO"
option="-n"

for i in $(seq -w 1 10); do
    log_file="./machine.${i}.log"
    truth_file="./machine.${i}.truth.log"
    grep -n "$sequence" "$log_file" > "$truth_file"
done