#!/bin/bash

# Define the path to the DFSClient executable
DFSCLIENT_EXECUTABLE="./DFSClient"

# Check if the DFSClient executable exists
if [ ! -f "$DFSCLIENT_EXECUTABLE" ]; then
    echo "DFSClient executable not found!"
    exit 1
fi

# Define the commands to be sent to DFSClient
COMMANDS=$(cat <<EOF
append ./business/business_6.txt AAA
append ./business/business_7.txt AAA
get AAA aaa
exit
EOF
)

# Run the DFSClient and pipe the commands into it
echo "$COMMANDS" | $DFSCLIENT_EXECUTABLE