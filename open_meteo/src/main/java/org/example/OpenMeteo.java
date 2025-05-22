package org.example;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.json.JSONArray;
import org.json.JSONObject;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

public class OpenMeteo {

    private final String apiUrl;
    private static final AtomicLong sequenceNumber = new AtomicLong(1);
    private static final long stationId = Long.parseLong(System.getenv().getOrDefault("STATION_ID", "0"));

    public OpenMeteo(String latitude, String longitude) {
        this.apiUrl = buildMeteoApiUrl(latitude, longitude);
    }

    private String buildMeteoApiUrl(String latitude, String longitude) {
        return String.format("https://api.open-meteo.com/v1/forecast?latitude=%s&longitude=%s" +
                        "&hourly=relativehumidity_2m,windspeed_80m,temperature_80m&current_weather=true" +
                        "&temperature_unit=fahrenheit&timeformat=unixtime&forecast_days=1&timezone=Africa%%2FCairo",
                latitude, longitude);
    }

    private String fetchDataFromOpenMeteo() throws IOException {
        URL url = new URL(apiUrl);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("GET");
        conn.setRequestProperty("Accept", "application/json");

        StringBuilder responseBody = new StringBuilder();
        try (Scanner scanner = new Scanner(conn.getInputStream())) {
            while (scanner.hasNext()) {
                responseBody.append(scanner.nextLine());
            }
        }
        return responseBody.toString();
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka:9092");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        OpenMeteo openMeteo = new OpenMeteo("30.0444", "31.2357");

        while (true) {
            if (new Random().nextDouble() < 0.1) {
                Thread.sleep(1000);
                continue;
            }

            Map<String, Object> message = openMeteo.buildWeatherMessage();
            String messageStr = new ObjectMapper().writeValueAsString(message);
            System.out.println(messageStr);

            producer.send(new ProducerRecord<>("weather_data", String.valueOf(stationId), messageStr));
            Thread.sleep(1000);
        }
    }

    public Map<String, Object> buildWeatherMessage() throws IOException {
        String responseBody = this.fetchDataFromOpenMeteo();
        JSONObject jsonObject = new JSONObject(responseBody);
        JSONObject hourly = jsonObject.getJSONObject("hourly");

        JSONArray timeArr = hourly.getJSONArray("time");
        JSONArray humidityArr = hourly.getJSONArray("relativehumidity_2m");
        JSONArray windArr = hourly.getJSONArray("windspeed_80m");
        JSONArray tempArr = hourly.getJSONArray("temperature_80m");

        int lastIdx = timeArr.length() - 1;
        long timestamp = timeArr.getLong(lastIdx);

        Map<String, Integer> weather = new HashMap<>();
        weather.put("humidity", humidityArr.getInt(lastIdx));
        weather.put("temperature", tempArr.getInt(lastIdx));
        weather.put("wind_speed", windArr.getInt(lastIdx));

        Map<String, Object> message = new LinkedHashMap<>();
        message.put("station_id", stationId);
        message.put("s_no", sequenceNumber.getAndIncrement());
        message.put("battery_status", "high"); // OpenMeteo doesn't provide battery, so set a default
        message.put("status_timestamp", timestamp);
        message.put("weather", weather);

        return message;
    }
}