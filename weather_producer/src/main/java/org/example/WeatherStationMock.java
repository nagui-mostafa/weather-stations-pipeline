package org.example;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

public class WeatherStationMock {

    private static final Random random = new Random();
    private static final AtomicLong sequenceNumber = new AtomicLong(1);
    private static final long stationId = Long.parseLong(System.getenv().getOrDefault("STATION_ID", "1"));

    public static void main(String[] args) throws InterruptedException, JsonProcessingException {
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka:9092");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Create the Kafka Producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        while (true) {
            // First increment the sequence number regardless of whether message is sent
            long currentSequence = sequenceNumber.getAndIncrement();

            // In the main loop:
            if (currentSequence % 10 == 0) {
                // Drop messages with sequence numbers divisible by 10
                System.out.println("Dropping message with sequence number: " + currentSequence);
                Thread.sleep(1000);
                continue;
            }

            String batteryStatus = getRandomBatteryStatus();
            long timestamp = System.currentTimeMillis() / 1000;

            Map<String, Object> message = new LinkedHashMap<>();
            message.put("station_id", stationId);
            message.put("s_no", currentSequence);
            message.put("battery_status", batteryStatus);
            message.put("status_timestamp", timestamp);

            Map<String, Integer> weather = new HashMap<>();
            weather.put("humidity", getRandomInt(20, 100)); // example range
            weather.put("temperature", getRandomInt(60, 120)); // in Fahrenheit
            weather.put("wind_speed", getRandomInt(0, 50)); // in km/h

            message.put("weather", weather);

            // Convert the message to JSON string
            String messageStr = new ObjectMapper().writeValueAsString(message);
            System.out.println(messageStr);

            // Send the message to Kafka topic "weather_data"
            producer.send(new ProducerRecord<>("weather_data", String.valueOf(stationId), messageStr));

            Thread.sleep(1000); // wait 1 second
        }

        // Close the producer when done (this won't be reached as we have infinite loop)
        // producer.close();
    }

    private static String getRandomBatteryStatus() {
        int r = random.nextInt(100);
        if (r < 30) return "low";
        else if (r < 70) return "medium";
        else return "high";
    }

    private static int getRandomInt(int min, int max) {
        return random.nextInt(max - min + 1) + min;
    }
}
