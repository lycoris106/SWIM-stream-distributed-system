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
create ./business/business_11.txt AAA
create ./business/business_12.txt BBB
create ./business/business_13.txt CCC
create ./business/business_14.txt DDD
create ./business/business_15.txt EEE
exit
EOF
)

# Run the DFSClient and pipe the commands into it
echo "$COMMANDS" | $DFSCLIENT_EXECUTABLE