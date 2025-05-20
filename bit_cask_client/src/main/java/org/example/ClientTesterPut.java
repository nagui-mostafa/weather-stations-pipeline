package org.example;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;

import static java.lang.Thread.sleep;

public class ClientTesterPut {

    private static final String API_URL = "http://localhost:4567/store/";
    private static final Random random = new Random();
    private static final AtomicInteger sequenceNumber = new AtomicInteger(0);
    private static final ObjectMapper mapper = new ObjectMapper();
    private static BufferedWriter logWriter;

    public static void main(String[] args) throws Exception {
        List<String> stationIds = Arrays.asList("station_1", "station_2", "station_3", "station_4");
        logWriter = new BufferedWriter(new FileWriter("put_requests.log", true));

        for (int i = 0; i < 1000; i++) {
            String stationId = stationIds.get(random.nextInt(stationIds.size()));
            String jsonPayload = createRandomMessage(stationId);
            sendPutRequest(stationId, jsonPayload);
            sleep(20_000);
        }
        logWriter.close();

    }

    private static String createRandomMessage(String stationId) throws Exception {
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("station_id", stationId);
        message.put("s_no", sequenceNumber.getAndIncrement());
        message.put("battery_status", random.nextBoolean());
        message.put("status_timestamp", System.currentTimeMillis());

        Map<String, Integer> weather = new HashMap<>();
        weather.put("humidity", 50 + sequenceNumber.get());
        weather.put("temperature", 20 + sequenceNumber.get());
        weather.put("wind_speed", 10 + sequenceNumber.get());

        message.put("weather", weather);

        return mapper.writeValueAsString(message);
    }

    private static int getRandomInt(int min, int max) {
        return random.nextInt(max - min + 1) + min;
    }


    private static void sendPutRequest(String key, String jsonPayload) throws Exception {
        // سجل الرسالة في الملف مع الطابع الزمني
        logWriter.write(System.currentTimeMillis() + " PUT " + key + " Payload: " + jsonPayload);
        logWriter.newLine();
        logWriter.flush();

        URL url = new URL(API_URL + key);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("PUT");
        conn.setRequestProperty("Content-Type", "application/json; utf-8");
        conn.setDoOutput(true);

        try (OutputStream os = conn.getOutputStream()) {
            byte[] input = jsonPayload.getBytes("utf-8");
            os.write(input, 0, input.length);
        }

        int responseCode = conn.getResponseCode();
        System.out.println("PUT " + key + " Response Code: " + responseCode);

        conn.disconnect();
    }

}
