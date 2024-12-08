#!/bin/zsh

# Usage: ./cleanup.sh <start_machine>
# Example: ./cleanup.sh 5301

if [ $# -ne 1 ]; then
    echo "Usage: $0 <start_machine>"
    echo "Example: $0 5301"
    exit 1
fi

start=$1
n=10

# Generate machine list
machines=()
for ((i=0; i<n; i++)); do
    machine_num=$((start + i))
    machines+=("chihful2@fa24-cs425-$machine_num.cs.illinois.edu")
done

# Run cleanup on each machine
for machine in $machines; do
    echo "Cleaning up demo files on $machine..."
    ssh $machine 'rm -f ~/g53/demo*'
done

echo "Cleanup complete."