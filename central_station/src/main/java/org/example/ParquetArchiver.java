package org.example;

import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ParquetArchiver {
  private static final Logger logger = LoggerFactory.getLogger(ParquetArchiver.class);
  private static final int BATCH_SIZE = 10000; // 10K records per file
  private static final String OUTPUT_DIR = "/app/weather_status_archive";

  // Thread-safe storage: Key = "stationId_date", Value = batch of messages
  private static final ConcurrentHashMap<String, List<Map<String, Object>>> stationBatches =
          new ConcurrentHashMap<>();

  // Date formatter for partitioning
  private static final DateTimeFormatter DATE_FORMATTER =
          DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneId.systemDefault());

  // Schema (unchanged)
  private static final MessageType SCHEMA = Types.buildMessage()
          .required(PrimitiveType.PrimitiveTypeName.INT64).named("station_id")
          .required(PrimitiveType.PrimitiveTypeName.INT64).named("s_no")
          .required(PrimitiveType.PrimitiveTypeName.BINARY)
          .as(LogicalTypeAnnotation.stringType())
          .named("battery_status")
          .required(PrimitiveType.PrimitiveTypeName.INT64).named("status_timestamp")
          .requiredGroup()
          .required(PrimitiveType.PrimitiveTypeName.INT32).named("humidity")
          .required(PrimitiveType.PrimitiveTypeName.INT32).named("temperature")
          .required(PrimitiveType.PrimitiveTypeName.INT32).named("wind_speed")
          .named("weather")
          .named("WeatherMessage");

  public static void archive(Map<String, Object> message) {
    long stationId = ((Number) message.get("station_id")).longValue();
    long timestamp = ((Number) message.get("status_timestamp")).longValue();
    String datePartition = getDatePartition(timestamp);
    String key = stationId + "_" + datePartition; // Composite key

    // Add message to the batch for this station/date
    stationBatches.compute(key, (k, batch) -> {
      if (batch == null) {
        batch = new ArrayList<>();
      }
      batch.add(message);

      // Write batch if it reaches 10K
      if (batch.size() >= BATCH_SIZE) {
        writeBatchForStation(key, batch);
        return new ArrayList<>(); // Reset batch
      }
      return batch;
    });
  }

  // Flush all remaining batches on shutdown
  public static void flushAll() {
    stationBatches.forEach((key, batch) -> {
      if (!batch.isEmpty()) {
        writeBatchForStation(key, batch);
      }
    });
    stationBatches.clear();
  }

  private static void writeBatchForStation(String key, List<Map<String, Object>> batch) {
    String[] parts = key.split("_");
    long stationId = Long.parseLong(parts[0]);
    String date = parts[1];

    String partitionDir = String.format("%s/station_id=%d/date=%s",
            OUTPUT_DIR, stationId, date);
    String filename = "weather_data_" + System.currentTimeMillis() + ".parquet";
    Path path = new Path(partitionDir + "/" + filename);

    try {
      // Create directory if it doesn't exist
      java.nio.file.Path dirPath = java.nio.file.Paths.get(partitionDir);
      if (!java.nio.file.Files.exists(dirPath)) {
        java.nio.file.Files.createDirectories(dirPath);
      }

      // Write the Parquet file
      Configuration conf = new Configuration();
      GroupWriteSupport.setSchema(SCHEMA, conf);

      try (ParquetWriter<Group> writer = new ParquetWriter<>(
              path,
              new GroupWriteSupport(),
              CompressionCodecName.UNCOMPRESSED,
              ParquetWriter.DEFAULT_BLOCK_SIZE,
              ParquetWriter.DEFAULT_PAGE_SIZE,
              ParquetWriter.DEFAULT_PAGE_SIZE,
              ParquetWriter.DEFAULT_IS_DICTIONARY_ENABLED,
              ParquetWriter.DEFAULT_IS_VALIDATING_ENABLED,
              ParquetProperties.WriterVersion.PARQUET_2_0,
              conf
      )) {
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(SCHEMA);
        for (Map<String, Object> msg : batch) {
          Group group = groupFactory.newGroup()
                  .append("station_id", ((Number) msg.get("station_id")).longValue())
                  .append("s_no", ((Number) msg.get("s_no")).longValue())
                  .append("battery_status", Binary.fromString(msg.get("battery_status").toString()))
                  .append("status_timestamp", ((Number) msg.get("status_timestamp")).longValue());

          Map<String, Integer> weather = (Map<String, Integer>) msg.get("weather");
          group.addGroup("weather")
                  .append("humidity", weather.get("humidity"))
                  .append("temperature", weather.get("temperature"))
                  .append("wind_speed", weather.get("wind_speed"));

          writer.write(group);
        }
        logger.info("Wrote {} records for station {} (date={}) to: {}",
                batch.size(), stationId, date, path);
      }
    } catch (IOException e) {
      logger.error("Failed to write batch for station {} (date={})", stationId, date, e);
    }
  }

  private static String getDatePartition(long timestampSeconds) {
    Instant instant = Instant.ofEpochSecond(timestampSeconds);
    return DATE_FORMATTER.format(instant);
  }
}