package org.example;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Map;
import java.util.Properties;

public class RainTriggerAppDSL {

    public static void main(String[] args) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put("application.id", "rain-trigger-dsl-app");
        props.put("default.key.serde", Serdes.String().getClass().getName());
        props.put("default.value.serde", Serdes.String().getClass().getName());

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> weatherStream = builder.stream("weather_data");

        KStream<String, String> rainAlerts = weatherStream
                .filter((key, value) -> {
                    try {
                        Map<String, Object> message = mapper.readValue(value, Map.class);
                        Map<String, Integer> weather = (Map<String, Integer>) message.get("weather");
                        int humidity = weather.get("humidity");
                        System.out.println("Humidity = " + humidity + " — Alert sent");

                        return humidity > 70;
                    } catch (Exception e) {
                        e.printStackTrace();
                        return false;
                    }
                })
                .mapValues(value -> {
                    try {
                        Map<String, Object> message = mapper.readValue(value, Map.class);

                        Object stationId = message.get("station_id");
                        Object sNo = message.get("s_no");

                        return "ALERT: It's raining! station_id=" + stationId + ", s_no=" + sNo;
                    } catch (Exception e) {
                        e.printStackTrace();
                        return "ALERT: It's raining! (failed to extract metadata)";
                    }
                });

        rainAlerts.to("rain_alerts");
        System.out.println("Yes");
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();
    }

}

