#!/bin/zsh

# Prerequisite: 
# 1. Use zsh as shell 
# 2. Install tmux
# 3. Use ssh key agent for each VM to skip typing password 

# Usage:
# Arg 1: start: the master node number
# Arg 2: n: the number of all machines
# E.g. start=5306, n=5: VM06 as master, VM07-VM10 as workers

# Check if the correct number of arguments are passed
if [ $# -ne 2 ]; then
    echo "Usage: $0 <start_machine> <number_of_machines>"
    echo "Example: $0 5306 5"
    exit 1
fi

# Get arguments
start=$1
n=$2

# Create a named pipe for commands
FIFO="/tmp/tmux_commands_$$"
[ -e "$FIFO" ] && rm "$FIFO"
mkfifo "$FIFO"

# Cleanup function
cleanup() {
    rm -f "$FIFO"
    tmux kill-session -t storm_session 2>/dev/null
}
trap cleanup EXIT

# Generate a list of machines
machines=()
for ((i=0; i<n; i++)); do
    machine_num=$((start + i))
    machines+=("sianc2@fa24-cs425-$machine_num.cs.illinois.edu")
done

# Define the programs
master_program="~/workspace/g53/ServiceManager StormMaster"
worker_program="~/workspace/g53/ServiceManager StormWorker"

# Kill existing tmux session
tmux kill-session -t storm_session 2>/dev/null
tmux new-session -d -s storm_session

# Initialize pane counter
pane=0

# Create panes and send commands
for machine in $machines; do
    if [ $pane -eq 0 ]; then
        tmux send-keys -t storm_session:0.$pane "ssh -t $machine 'stdbuf -o0 $master_program'" C-m
    else
        tmux split-window -h -t storm_session
        tmux send-keys -t storm_session:0.$pane "ssh -t $machine 'stdbuf -o0 $worker_program'" C-m
    fi
    pane=$((pane + 1))
done

# Adjust layout
tmux select-layout -t storm_session even-horizontal
tmux set-window-option -t storm_session synchronize-panes off

# Function to send joins and then list_mem
send_commands() {
    local total_panes=$1
    
    # Send joins to workers
    for ((i=1; i<total_panes; i++)); do
        sleep 2
        echo "Sending join to worker $i"
        tmux send-keys -t storm_session:0.$i "join" C-m
    done
    
    # Wait 3 seconds after all joins
    sleep 3
    
    # Add cmd to be auto sent here, example of list_mem to master node below
    echo "Sending list_mem to master"
    tmux send-keys -t storm_session:0.0 "list_mem" C-m
}

# Function to handle commands from FIFO
handle_commands() {
    while read cmd < "$FIFO"; do
        case "$cmd" in
            "quit")
                echo "Sending Ctrl-C to all panes..."
                tmux set-window-option -t storm_session synchronize-panes on
                tmux send-keys -t storm_session:0 C-c
                sleep 1
                tmux send-keys -t storm_session:0 "exit" C-m
                tmux kill-session -t storm_session
                exit 0
                ;;
            *)
                echo "Unknown command: $cmd"
                echo "Available commands: quit"
                ;;
        esac
    done
}

# Start command handling in background
handle_commands &

# Run the join-sending function in background
send_commands $pane &

# Print instructions
echo "Session started. Available commands:"
echo "- quit: Send Ctrl-C to all panes and exit"
echo "Enter commands here:"

# Open tmux in a new terminal window
osascript -e '
    tell application "Terminal"
        do script "tmux attach-session -t storm_session"
    end tell
' &

# Read commands from terminal and write to FIFO
while read -r cmd; do
    echo "$cmd" > "$FIFO"
done