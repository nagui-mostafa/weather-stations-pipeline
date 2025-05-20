package org.example;

import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;

public class BitCaskStore {

    private final File dataDir;
    private final Map<String, FilePosition> index = new ConcurrentHashMap<>();
    private final ScheduledExecutorService compactionScheduler = Executors.newSingleThreadScheduledExecutor();

    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();
    private SegmentWriter currentWriter;
    private static final long MAX_SEGMENT_SIZE = 5 * 1024 * 1024; // 5 MB

    public BitCaskStore(String dataDirectory) throws IOException {
        this.dataDir = new File(dataDirectory);
        if (!dataDir.exists()) dataDir.mkdirs();

        loadIndex();
        openNewSegmentWriter();
        scheduleCompaction();
    }
    /// @put service
    public void put(String key, String value) throws IOException {
        rwLock.writeLock().lock();
        try {
            byte[] keyBytes = key.getBytes("UTF-8");
            byte[] valueBytes = value.getBytes("UTF-8");

            // تحقق من حجم الملف الحالي، ولو تجاوز الحد، نعمل rollover
            if (currentWriter.size() + keyBytes.length + valueBytes.length + 8 > MAX_SEGMENT_SIZE) {
                currentWriter.close();
                openNewSegmentWriter();
            }

            long offset = currentWriter.getFilePointer();
            currentWriter.writeEntry(keyBytes, valueBytes);

            FilePosition pos = new FilePosition(currentWriter.getFileName(), offset, valueBytes.length);
            index.put(key, pos);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /// @get service, gets single element
    public String get(String key) throws IOException {
        rwLock.readLock().lock();
        try {
            System.out.println(key);
            System.out.println(index);
            FilePosition pos = index.get(key);
            if (pos == null) {
                return null;
            }

            File segmentFile = new File(dataDir, pos.fileName);
            if (!segmentFile.exists()) {
                throw new FileNotFoundException("Segment file not found: " + pos.fileName);
            }

            return SegmentReader.readValue(segmentFile.getAbsolutePath(), pos.offset, pos.valueSize);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public Map<String, FilePosition> getIndexSnapshot() {
        rwLock.readLock().lock();
        try {
            return new HashMap<>(index);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private void loadIndex() throws IOException {
        File[] hintFiles = dataDir.listFiles((dir, name) -> name.endsWith(".hint"));
        if (hintFiles != null && hintFiles.length > 0) {
            for (File hintFile : hintFiles) {
                loadIndexFromHintFile(hintFile);
            }
        } else {
            File[] segmentFiles = dataDir.listFiles((dir, name) -> name.endsWith(".db"));
            if (segmentFiles != null) {
                for (File segmentFile : segmentFiles) {
                    rebuildIndexFromSegment(segmentFile);
                }
            }
        }
    }

    private void loadIndexFromHintFile(File hintFile) throws IOException {
        try (BufferedReader reader = new BufferedReader(new FileReader(hintFile))) {
            String line;
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split(" ");
                if (parts.length == 4) {
                    String key = parts[0];
                    String fileName = parts[1];
                    long offset = Long.parseLong(parts[2]);
                    int valueSize = Integer.parseInt(parts[3]);

                    FilePosition pos = new FilePosition(fileName, offset, valueSize);
                    index.put(key, pos);
                }
            }
        }
    }

    private void rebuildIndexFromSegment(File segmentFile) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(segmentFile, "r")) {
            long offset = 0;
            while (offset < raf.length()) {
                raf.seek(offset);
                int keyLength = raf.readInt();
                int valueLength = raf.readInt();

                byte[] keyBytes = new byte[keyLength];
                raf.readFully(keyBytes);
                String key = new String(keyBytes, "UTF-8");

                raf.skipBytes(valueLength);

                FilePosition pos = new FilePosition(segmentFile.getName(), offset, valueLength);
                index.put(key, pos);

                offset += 4 + 4 + keyLength + valueLength;
            }
        }
    }

    private void openNewSegmentWriter() throws IOException {
        String fileName = "segment-" + System.currentTimeMillis() + ".db";
        File file = new File(dataDir, fileName);
        currentWriter = new SegmentWriter(file.getAbsolutePath());
    }

    private void scheduleCompaction() {
        compactionScheduler.scheduleAtFixedRate(() -> {
            try {
                compactSegments();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }, 1, 1, TimeUnit.MINUTES);
    }

    private void compactSegments() throws IOException {
        rwLock.writeLock().lock();
        try {
            System.out.println("Compaction is on...");

            currentWriter.close();

            File[] segmentFiles = dataDir.listFiles((dir, name) -> name.endsWith(".db"));
            if (segmentFiles == null || segmentFiles.length == 0) {
                openNewSegmentWriter();
                return;
            }
            File[] hintFiles = dataDir.listFiles((dir, name) -> name.endsWith(".hint"));


            String compactFileName = "segment-" + System.currentTimeMillis() + ".db";
            File compactFile = new File(dataDir, compactFileName);
            SegmentWriter compactWriter = new SegmentWriter(compactFile.getAbsolutePath());

            Map<String, FilePosition> newIndex = new HashMap<>();

            for (Map.Entry<String, FilePosition> entry : index.entrySet()) {
                String key = entry.getKey();
                FilePosition pos = entry.getValue();

                File segmentFile = new File(dataDir, pos.fileName);
                if (!segmentFile.exists()) continue;

                String value = SegmentReader.readValue(segmentFile.getAbsolutePath(), pos.offset, pos.valueSize);

                long offset = compactWriter.getFilePointer();
                byte[] keyBytes = key.getBytes("UTF-8");
                byte[] valueBytes = value.getBytes("UTF-8");

                compactWriter.writeEntry(keyBytes, valueBytes);

                FilePosition newPos = new FilePosition(compactFileName, offset, valueBytes.length);
                newIndex.put(key, newPos);
            }

            compactWriter.close();

            for (File f : segmentFiles) {
                if (!f.equals(compactFile)) {
                    f.delete();
                }
            }
            if (hintFiles != null) {
                for (File hintFile : hintFiles) {
                    hintFile.delete();
                }
            }

            index.clear();
            index.putAll(newIndex);

            openNewSegmentWriter();
            writeHintFile(compactFileName, newIndex);

            System.out.println("Compaction finished.");
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private void writeHintFile(String segmentFileName, Map<String, FilePosition> indexToWrite) throws IOException {
        File hintFile = new File(dataDir, segmentFileName + ".hint");
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(hintFile))) {
            for (Map.Entry<String, FilePosition> entry : indexToWrite.entrySet()) {
                String key = entry.getKey();
                FilePosition pos = entry.getValue();
                writer.write(String.format("%s %s %d %d%n", key, pos.fileName, pos.offset, pos.valueSize));
            }
        }
    }

    public void shutdown() throws IOException {
        compactionScheduler.shutdown();
        currentWriter.close();
    }
}