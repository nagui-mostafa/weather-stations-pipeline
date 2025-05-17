package org.example;

import com.basho.riak.client.api.RiakClient;
import com.basho.riak.client.api.commands.kv.StoreValue;
import com.basho.riak.client.core.query.Location;
import com.basho.riak.client.core.query.Namespace;
import com.basho.riak.client.core.query.RiakObject;
import com.basho.riak.client.core.util.BinaryValue;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Map;
import java.util.Properties;

public class KafkaToRiak {
    public static void main(String[] args) throws Exception {
        // إعداد Riak client
        RiakClient riakClient = RiakClient.newClient(8087, "127.0.0.1");
        Namespace bucket = new Namespace("default", "weather");

        Properties props = new Properties();
        props.put("bootstrap.servers", "127.0.0.1:9092");
        props.put("application.id", "weather-to-riak-app");
        props.put("default.key.serde", Serdes.String().getClass().getName());
        props.put("default.value.serde", Serdes.String().getClass().getName());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> weatherStream = builder.stream("weather_data");

        ObjectMapper mapper = new ObjectMapper();

        weatherStream.foreach((key, value) -> {
            try {
                Map<String, Object> msg = mapper.readValue(value, Map.class);
                Object stationIdObj = msg.get("station_id");
                if (stationIdObj != null) {
                    String stationId = stationIdObj.toString();

                    Location location = new Location(bucket, stationId);

                    RiakObject riakObject = new RiakObject()
                            .setValue(BinaryValue.create(value));

                    StoreValue store = new StoreValue.Builder(riakObject)
                            .withLocation(location)
                            .build();

                    riakClient.execute(store);
                    System.out.println("Stored latest state for station " + stationId);
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();
    }
}
