package org.example;

import java.io.*;

public class SegmentWriter {
    private final File file;
    private final RandomAccessFile raf;

    public SegmentWriter(String filePath) throws IOException {
        this.file = new File(filePath);
        this.raf = new RandomAccessFile(file, "rw");
        raf.seek(file.length());  // الكتابة في نهاية الملف
    }

    public void writeEntry(byte[] keyBytes, byte[] valueBytes) throws IOException {
        raf.writeInt(keyBytes.length);
        raf.writeInt(valueBytes.length);
        raf.write(keyBytes);
        raf.write(valueBytes);
    }

    public long getFilePointer() throws IOException {
        return raf.getFilePointer();
    }

    public String getFileName() {
        return file.getName();
    }

    public long size() throws IOException {
        return raf.length();
    }
    public void close() throws IOException {
        raf.close();
    }
}
