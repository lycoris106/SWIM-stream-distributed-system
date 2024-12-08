#!/bin/bash

# List of machines and commands to run
declare -A machines=(
    ["machine1"]="chihful2@fa24-cs425-5301.cs.illinois.edu"
    ["machine2"]="chihful2@fa24-cs425-5302.cs.illinois.edu"
    ["machine3"]="chihful2@fa24-cs425-5303.cs.illinois.edu"
)

program="~/g53/test_ssh"  # Replace with the program to execute remotely
args="5"

# Kill existing session if it exists
tmux kill-session -t my_session 2>/dev/null

# Start a new tmux session
tmux new-session -d -s my_session

# Create panes and send commands
first=true
for machine in "${machines[@]}"; do
    if $first; then
        # First pane already exists
        tmux send-keys -t my_session "ssh $machine '$program $args'" C-m
        first=false
    else
        # Split horizontally (-h flag) and stay in the current pane (-d flag)
        tmux split-window -h -t my_session -d
        tmux send-keys -t my_session "ssh $machine '$program $args'" C-m
    fi
done

# Adjust the layout
tmux select-layout -t my_session even-horizontal

# Make sure all panes are evenly sized
tmux set-window-option -t my_session synchronize-panes on

# Attach to the session
tmux attach-session -t my_session