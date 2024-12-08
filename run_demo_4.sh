#!/bin/zsh

# Prerequisite: 
# 1. Use zsh as shell 
# 2. Install tmux
# 3. Use ssh key agent for each VM to skip typing password 

# Usage:
# Arg 1: start: the master node number
# Arg 2: n: the number of all machines
# Arg 3: Demo 1 argument (e.g., "Unpunched")
# Arg 4: Demo 2 argument (e.g., "Punched Telespar")
# E.g. start=5306, n=5: VM06 as master, VM07-VM10 as workers

# Check if the correct number of arguments are passed
# if [ $# -ne 4 ]; then
#     echo "Usage: $0 <start_machine> <number_of_machines>"
#     echo "Example: $0 5306 5"
#     exit 1
# fi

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
    machines+=("chihful2@fa24-cs425-$machine_num.cs.illinois.edu")
done

# Define the programs
master_program="./ServiceManager StormMaster"
worker_program="./ServiceManager StormWorker"

# Kill existing tmux session
tmux kill-session -t storm_session 2>/dev/null
tmux new-session -d -s storm_session

# Initialize pane counter
pane=0

# Create panes and send commands
for machine in $machines; do
    if [ $pane -eq 0 ]; then
        tmux send-keys -t storm_session:0.$pane "ssh -t $machine 'cd ~/g53 && stdbuf -o0 $master_program'" C-m
    else
        tmux split-window -t storm_session
        tmux send-keys -t storm_session:0.$pane "ssh -t $machine 'cd ~/g53 && stdbuf -o0 $worker_program'" C-m
    fi
    tmux select-layout -t storm_session tiled
    pane=$((pane + 1))
done

# Turn off synchronize-panes
tmux set-window-option -t storm_session synchronize-panes off

# Function to send joins and then list_mem
send_commands() {
    local total_panes=$1
    
    # Send joins to workers
    for ((i=1; i<total_panes; i++)); do
        sleep 4
        echo "Sending join to worker $i"
        tmux send-keys -t storm_session:0.$i "join" C-m
    done
    
    # Wait 3 seconds after all joins
    # sleep 3
    
    # Add cmd to be auto sent here, example of list_mem to master node below
    echo "Starting Demo 3"

    sleep 6
    tmux send-keys -t storm_session:0.0 "storm op_app2_1 0 op_app2_2 3 TrafficSigns_10000 demo_4 3 Punched Telespar" C-m

    # Kill two VMs
    echo "Killing to VMs"

    sleep 1.5
    tmux set-window-option -t storm_session synchronize-panes off
    echo "Sending Ctrl-C to workers 1 and 2..."
    tmux send-keys -t storm_session:0.1 C-c
    tmux send-keys -t storm_session:0.4 C-c
    tmux set-window-option -t storm_session synchronize-panes on


    echo "Demo 1 finished"
}

handle_commands() {
    while read cmd < "$FIFO"; do
        case "$cmd" in
            "quit")
                # Send Ctrl-C to all panes
                echo "Sending Ctrl-C to all panes..."
                tmux set-window-option -t storm_session synchronize-panes on
                tmux send-keys -t storm_session:0 C-c

                sleep 1  # Allow processes to terminate

                # Kill the tmux session
                echo "Killing the tmux session..."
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