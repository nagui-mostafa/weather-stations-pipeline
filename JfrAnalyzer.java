import jdk.jfr.consumer.*;

import java.nio.file.Path;
import java.util.*;

public class JfrAnalyzer {
    public static void main(String[] args) throws Exception {
        String jfrPath = args.length > 0 ? args[0] : "profiling/recording.jfr";
        System.out.println("Analyzing JFR file: " + jfrPath);
        RecordingFile recording = new RecordingFile(Path.of(jfrPath));

        // For memory usage by class
        Map<String, Long> classSizes = new HashMap<>();

        // For GC statistics
        int gcPauseCount = 0;
        long maxGcPauseDuration = 0;

        // For I/O operations
        List<Map<String, Object>> ioOperations = new ArrayList<>();

        long eventCount = 0;
        Set<String> eventTypes = new HashSet<>();

        while (recording.hasMoreEvents()) {
            RecordedEvent event = recording.readEvent();
            eventCount++;
            String eventName = event.getEventType().getName();
            eventTypes.add(eventName);

            try {
                // Memory allocation events
                if (eventName.equals("jdk.ObjectAllocationInNewTLAB") ||
                        eventName.equals("jdk.ObjectAllocationOutsideTLAB")) {

                    RecordedClass cls = event.getValue("objectClass");
                    if (cls != null) {
                        String className = cls.getName();
                        // Different events might have different field names
                        long size = 0;
                        if (event.hasField("allocationSize")) {
                            size = event.getLong("allocationSize");
                        } else if (event.hasField("size")) {
                            size = event.getLong("size");
                        } else if (event.hasField("bytes")) {
                            size = event.getLong("bytes");
                        }

                        if (size > 0) {
                            classSizes.merge(className, size, Long::sum);
                        }
                    }
                }

                // GC pauses
                if (eventName.equals("jdk.GCPhasePause")) {
                    gcPauseCount++;
                    long duration = event.getDuration().toMillis();
                    if (duration > maxGcPauseDuration) {
                        maxGcPauseDuration = duration;
                    }
                }

                // I/O operations
                if (eventName.contains("FileRead") || eventName.contains("FileWrite") ||
                        eventName.contains("SocketRead") || eventName.contains("SocketWrite")) {

                    Map<String, Object> ioDetails = new HashMap<>();
                    ioDetails.put("type", eventName);
                    ioDetails.put("duration", event.getDuration().toMillis() + " ms");

                    // Collect relevant fields based on event type
                    if (eventName.contains("File")) {
                        if (event.hasField("path")) {
                            RecordedObject pathObj = event.getValue("path");
                            if (pathObj != null) {
                                String path = pathObj.getString("name");
                                ioDetails.put("path", path);
                            }
                        }
                        if (event.hasField("bytesRead")) {
                            ioDetails.put("bytes", event.getLong("bytesRead") + " bytes read");
                        }
                        if (event.hasField("bytesWritten")) {
                            ioDetails.put("bytes", event.getLong("bytesWritten") + " bytes written");
                        }
                    } else if (eventName.contains("Socket")) {
                        if (event.hasField("host")) {
                            ioDetails.put("host", event.getValue("host"));
                        }
                        if (event.hasField("address")) {
                            ioDetails.put("address", event.getValue("address"));
                        }
                        if (event.hasField("port")) {
                            ioDetails.put("port", event.getInt("port"));
                        }
                        if (event.hasField("bytesRead")) {
                            ioDetails.put("bytes", event.getLong("bytesRead") + " bytes read");
                        }
                        if (event.hasField("bytesWritten")) {
                            ioDetails.put("bytes", event.getLong("bytesWritten") + " bytes written");
                        }
                    }

                    ioOperations.add(ioDetails);
                }
            } catch (Exception e) {
                System.err.println("Error processing event: " + eventName + ": " + e.getMessage());
            }
        }

        // Print diagnostic information
        System.out.println("Processed " + eventCount + " events of " + eventTypes.size() + " different types");
        System.out.println("Event types found: " + eventTypes);

        // Print results
        System.out.println("\n--- Top 10 Classes with highest total memory ---");
        if (classSizes.isEmpty()) {
            System.out.println("No memory allocation data found in the recording");
        } else {
            classSizes.entrySet().stream()
                    .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                    .limit(10)
                    .forEach(e -> System.out.println(e.getKey() + ": " + e.getValue() + " bytes"));
        }

        System.out.println("\n--- GC Statistics ---");
        System.out.println("GC pause count: " + gcPauseCount);
        System.out.println("Max GC pause duration: " + maxGcPauseDuration + " ms");

        System.out.println("\n--- I/O Operations (first 20) ---");
        ioOperations.stream().limit(20).forEach(io -> {
            System.out.println(io.get("type") + ": " + io);
        });
        System.out.println("Total I/O operations: " + ioOperations.size());
    }
}