package org.example;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;

public class KafkaConsumer {
  private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);
  private static final String TOPIC = "weather_data";
  private static final String GROUP_ID = "central-station-group";
  private static final String BOOTSTRAP_SERVERS = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
  private static final boolean ELASTICSEARCH_ENABLED = Boolean.parseBoolean(
          System.getenv().getOrDefault("ELASTICSEARCH_ENABLED", "false"));

  private final org.apache.kafka.clients.consumer.KafkaConsumer<String, String> consumer;
  private final ElasticClient elasticClient;
  private boolean running = true;

  public KafkaConsumer() {
    Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
    props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

    this.consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<>(props);

    // Only initialize ElasticClient if enabled
    if (ELASTICSEARCH_ENABLED) {
      logger.info("Elasticsearch integration enabled");
      this.elasticClient = new ElasticClient();
    } else {
      logger.info("Elasticsearch integration disabled");
      this.elasticClient = null;
    }

    Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
  }

  public void run() {
    try {
      consumer.subscribe(Collections.singleton(TOPIC));
      logger.info("Subscribed to topic: {}", TOPIC);

      BitCaskClient bitcaskClient = new BitCaskClient();

      while (running) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

        for (ConsumerRecord<String, String> record : records) {
          logger.info("Received message: key={}, value={}", record.key(), record.value());

          // Convert JSON to Map
          Map<String, Object> message = new ObjectMapper().readValue(record.value(), Map.class);

          // Archive to Parquet (always done)
          ParquetArchiver.archive(message);

          // Index to ElasticSearch (conditional)
          if (ELASTICSEARCH_ENABLED && elasticClient != null) {
            elasticClient.indexMessage(message);
          }

          // Store in BitCask - use station_id as key
          String stationId = String.valueOf(message.get("station_id"));
          logger.info("Storing message with key {} in BitCask", stationId);
          bitcaskClient.putMessage(stationId, record.value());
        }
      }
    } catch (WakeupException e) {
      // Ignore for shutdown
    } catch (JsonProcessingException e) {
      throw new RuntimeException(e);
    } finally {
      consumer.close();
      logger.info("Kafka consumer closed");
    }
  }

  private void shutdown() {
    logger.info("Shutting down consumer");
    running = false;
    consumer.wakeup();
    ParquetArchiver.flushAll(); // Flush remaining data

    // Index all archived data from Parquet files to Elasticsearch if enabled
    if (ELASTICSEARCH_ENABLED && elasticClient != null) {
      elasticClient.indexFromParquetFiles();
    }
  }

  public static void main(String[] args) {
    new KafkaConsumer().run();
  }
}