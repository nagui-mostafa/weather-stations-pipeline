package org.example;

public class FilePosition {
    public final String fileName;
    public final long offset;
    public final int valueSize;

    public FilePosition(String fileName, long offset, int valueSize) {
        this.fileName = fileName;
        this.offset = offset;
        this.valueSize = valueSize;
    }
}
