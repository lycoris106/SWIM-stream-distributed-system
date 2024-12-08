#!/bin/zsh

# Prerequisite: 
# 1. Use zsh as shell 
# 2. install tmux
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
    tmux kill-session -t dfs_session 2>/dev/null
}
trap cleanup EXIT

# Generate a list of machines based on start and n
machines=()
for ((i=0; i<n; i++)); do
    machine_num=$((start + i))
    machines+=("chihful2@fa24-cs425-$machine_num.cs.illinois.edu")
done

program="./ServiceManager"
args="DFSServer"

# Kill existing session if it exists
tmux kill-session -t dfs_session 2>/dev/null
tmux new-session -d -s dfs_session

# Initialize pane counter
pane=0

# Create panes and send commands for DFSServer
for machine in $machines; do
    if [ $pane -eq 0 ]; then
        # First pane already exists
        tmux send-keys -t dfs_session:0.$pane "ssh -t $machine 'cd ~/g53 && stdbuf -o0 $program $args'" C-m
    else
        # Simply split window for new panes
        tmux split-window -t dfs_session
        tmux send-keys -t dfs_session:0.$pane "ssh -t $machine 'cd ~/g53 && stdbuf -o0 $program $args'" C-m
    fi
    tmux select-layout -t dfs_session tiled
    pane=$((pane + 1))
done

# Create an additional pane for DFSClientMain on the master server
tmux split-window -t dfs_session
tmux select-layout -t dfs_session tiled
tmux send-keys -t dfs_session:0.$pane "ssh -t ${machines[1]} 'cd ~/g53 && stdbuf -o0 ./DFSClientMain'" C-m

# Turn off synchronize-panes
tmux set-window-option -t dfs_session synchronize-panes off

# Function to send joins and then run DFSClientMain commands
send_commands() {
    local total_server_panes=$((pane - 1))  # Number of DFSServer panes (excluding DFSClientMain)
    local client_pane=$pane  # DFSClientMain pane is the last one
    
    # Send joins to workers (only to DFSServer panes)
    for ((i=1; i<=total_server_panes; i++)); do
        sleep 3
        echo "Sending join to worker $i"
        tmux send-keys -t dfs_session:0.$i "join" C-m
    done
    
    # Wait 2 seconds after all joins
    sleep 2
    
    # Send list_mem to master
    echo "Sending list_mem to master"
    tmux send-keys -t dfs_session:0.0 "list_mem" C-m
    
    # Wait 2 seconds before starting DFSClientMain
    sleep 2
    
    # Start DFSClientMain commands
    # echo "Starting DFSClientMain"
    # tmux send-keys -t dfs_session:0.$client_pane "./DFSClientMain" C-m
    
    # Send create commands with delays
    sleep 3
    tmux send-keys -t dfs_session:0.$client_pane "create Traffic_Signs_pre_1000.txt TrafficSigns_1000" C-m
    
    sleep 3
    tmux send-keys -t dfs_session:0.$client_pane "create Traffic_Signs_pre_5000.txt TrafficSigns_5000" C-m
    
    sleep 6
    tmux send-keys -t dfs_session:0.$client_pane "create Traffic_Signs_pre_10000.txt TrafficSigns_10000" C-m
    
    sleep 6
    tmux send-keys -t dfs_session:0.$client_pane "exit" C-m
}


handle_commands() {
    while read cmd < "$FIFO"; do
        case "$cmd" in
            "quit")
                # Enable synchronization across all panes
                tmux set-window-option -t dfs_session synchronize-panes on

                # Send Ctrl-C to all panes
                echo "Sending Ctrl-C to terminate processes..."
                tmux send-keys -t dfs_session:0 C-c
                sleep 1  # Allow processes to terminate

                # Send exit to close SSH connections
                echo "Sending 'exit' to all panes..."
                tmux send-keys -t dfs_session:0 "exit" C-m
                sleep 1  # Allow shell sessions to close

                # Kill the tmux session
                echo "Killing the tmux session..."
                tmux kill-session -t dfs_session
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
        do script "tmux attach-session -t dfs_session"
    end tell
' &

# Read commands from terminal and write to FIFO
while read -r cmd; do
    echo "$cmd" > "$FIFO"
done