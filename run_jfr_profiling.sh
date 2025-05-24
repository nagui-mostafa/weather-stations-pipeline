#!/bin/bash

# Wait for all services to come up
echo "Waiting for services to initialize..."
sleep 30

# Get the central-station container ID
CONTAINER_ID=$(docker ps --filter "name=central-station" --format "{{.ID}}")

if [ -z "$CONTAINER_ID" ]; then
  echo "Central Station container not found"
  exit 1
fi

echo "Found Central Station container: $CONTAINER_ID"

# Get the Java process ID inside the container
PID=$(docker exec $CONTAINER_ID jcmd | grep app.jar | awk '{print $1}')

if [ -z "$PID" ]; then
  echo "Java process not found in container"
  exit 1
fi

echo "Found Java process: $PID"

# Create profiling directory if it doesn't exist
mkdir -p profiling

# Start JFR recording with more memory allocation events
echo "Starting JFR recording..."
docker exec $CONTAINER_ID jcmd $PID JFR.start \
  duration=60s \
  filename=/app/profiling/recording.jfr \
  settings=profile \
  name=CentralStationProfile \
  'jdk.ObjectAllocationInNewTLAB#enabled=true' \
  'jdk.ObjectAllocationOutsideTLAB#enabled=true'

echo "JFR recording started. Will run for 60 seconds..."
sleep 70  # Wait for recording to complete (60s + buffer)

echo "JFR recording completed. Ensuring file permissions..."
docker exec $CONTAINER_ID chmod 666 /app/profiling/recording.jfr

# Run JfrAnalyzer locally
echo "Running JfrAnalyzer locally..."
javac -cp "$JAVA_HOME/lib/jfr.jar" JfrAnalyzer.java
java -cp "$JAVA_HOME/lib/jfr.jar:." JfrAnalyzer profiling/recording.jfr > profiling/jfr_analysis.txt

echo "Analysis complete! Results saved to profiling/jfr_analysis.txt"