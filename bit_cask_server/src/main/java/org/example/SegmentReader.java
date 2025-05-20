package org.example;

import java.io.*;

public class SegmentReader {

    public static String readValue(String filePath, long offset, int valueSize) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(filePath, "r")) {
            raf.seek(offset);

            int keyLength = raf.readInt();
            int valueLength = raf.readInt();

            byte[] keyBytes = new byte[keyLength];
            raf.readFully(keyBytes); // ممكن نتجاهله في get

            byte[] valueBytes = new byte[valueLength];
            raf.readFully(valueBytes);

            return new String(valueBytes, "UTF-8");
        }
    }
}
