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
multiappend BBB fa24-cs425-5301.cs.illinois.edu fa24-cs425-5302.cs.illinois.edu fa24-cs425-5303.cs.illinois.edu fa24-cs425-5304.cs.illinois.edu ./business/business_1.txt ./business/business_2.txt ./business/business_3.txt ./business/business_4.txt 
merge BBB
exit
EOF
)

# Run the DFSClient and pipe the commands into it
echo "$COMMANDS" | $DFSCLIENT_EXECUTABLE