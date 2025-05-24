package org.example;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.stream.Collectors;

public class BitCaskClient {
    private static final Logger logger = LoggerFactory.getLogger(BitCaskClient.class);
    private final String bitcaskServerUrl;

    public BitCaskClient() {
        this.bitcaskServerUrl = System.getenv().getOrDefault("BITCASK_SERVER_URL", "http://localhost:4567");
        logger.info("BitCask client initialized with server URL: {}", bitcaskServerUrl);
    }

    public void putMessage(String key, String jsonPayload) {
        try {
            URL url = new URL(bitcaskServerUrl + "/bitcask/store/" + key);
            HttpURLConnection conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("PUT");
            conn.setRequestProperty("Content-Type", "application/json; utf-8");
            conn.setDoOutput(true);

            try (OutputStream os = conn.getOutputStream()) {
                byte[] input = jsonPayload.getBytes(StandardCharsets.UTF_8);
                os.write(input, 0, input.length);
            }

            int responseCode = conn.getResponseCode();
            logger.info("PUT {} to BitCask server, response code: {}", key, responseCode);

            conn.disconnect();
        } catch (Exception e) {
            logger.error("Error storing message in BitCask server", e);
        }
    }
}