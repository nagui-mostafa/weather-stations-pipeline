package org.example;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.indices.CreateIndexRequest;
import co.elastic.clients.elasticsearch.indices.ExistsRequest;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.ElasticsearchTransport;
import co.elastic.clients.transport.rest_client.RestClientTransport;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.http.HttpHost;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.File;
import java.io.IOException;
import java.net.ConnectException;
import java.util.*;
import java.util.concurrent.TimeUnit;

public class ElasticClient {
  private static final Logger logger = LoggerFactory.getLogger(ElasticClient.class);
  private static final String ELASTIC_HOST = System.getenv().getOrDefault("ELASTICSEARCH_HOST", "elasticsearch:9200");
  private static final String WEATHER_INDEX = "weather_data";
  private static final String ARCHIVE_DIR = "/app/weather_status_archive";
  private static final int MAX_RETRY_ATTEMPTS = 20;
  private static final int RETRY_DELAY_MS = 5000;
  private static final int BULK_SIZE = 1000;
  private ElasticsearchClient client;
  private final List<Map<String, Object>> pendingDocuments = new ArrayList<>();

  public ElasticClient() {
    // Add delay to allow Elasticsearch to start fully
    try {
      logger.info("Waiting for Elasticsearch to start...");
      TimeUnit.SECONDS.sleep(30);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    initializeClient();
  }

  private void initializeClient() {
    for (int attempt = 1; attempt <= MAX_RETRY_ATTEMPTS; attempt++) {
      try {
        logger.info("Attempting to connect to ElasticSearch at {} (attempt {}/{})",
                ELASTIC_HOST, attempt, MAX_RETRY_ATTEMPTS);

        // Parse host information
        String protocol = "http";
        String hostWithoutProtocol = ELASTIC_HOST;
        if (hostWithoutProtocol.startsWith("http://")) {
          hostWithoutProtocol = hostWithoutProtocol.substring(7);
        } else if (hostWithoutProtocol.startsWith("https://")) {
          hostWithoutProtocol = hostWithoutProtocol.substring(8);
        }

        String fullUrl = protocol + "://" + hostWithoutProtocol;
        logger.info("Connecting to Elasticsearch at: {}", fullUrl);

        HttpHost host = HttpHost.create(fullUrl);
        RestClientBuilder builder = RestClient.builder(host);

        // Configure timeouts
        builder.setRequestConfigCallback(requestConfigBuilder ->
                requestConfigBuilder
                        .setConnectTimeout(10000)
                        .setSocketTimeout(60000));

        // Add authentication for both HTTP and HTTPS
        builder.setHttpClientConfigCallback(httpClientBuilder -> {
          // Configure SSL if needed

          return httpClientBuilder;
        });

        RestClient restClient = builder.build();

        // Create the transport with Jackson mapper
        ElasticsearchTransport transport = new RestClientTransport(
                restClient, new JacksonJsonpMapper());

        // Create the API client
        client = new ElasticsearchClient(transport);

        // Verify connection with a ping
        if (ensureIndexExists()) {
          logger.info("Successfully connected to ElasticSearch at {}", fullUrl);
          return;
        }
      } catch (Exception e) {
        // Existing error handling code...
      }
    }
  }


  private boolean ensureIndexExists() {
    try {
      boolean exists = client.indices().exists(
              ExistsRequest.of(e -> e.index(WEATHER_INDEX))
      ).value();

      if (!exists) {
        client.indices().create(
                CreateIndexRequest.of(c -> c.index(WEATHER_INDEX))
        );
        logger.info("Created index {}", WEATHER_INDEX);
      } else {
        logger.info("Index {} already exists", WEATHER_INDEX);
      }
      return true;
    } catch (IOException e) {
      logger.error("Failed to create or verify Elasticsearch index", e);
      return false;
    }
  }
  private Map<String, Object> prepareMessageForIndexing(Map<String, Object> message) {
    // Create a copy to avoid modifying the original
    Map<String, Object> indexableMessage = new HashMap<>(message);

    // Add proper datetime field (converting seconds to milliseconds)
    if (message.containsKey("status_timestamp")) {
      long timestampSecs = ((Number) message.get("status_timestamp")).longValue();
      // Convert to ISO-8601 date string for Elasticsearch to recognize as date type
      String formattedDate = java.time.Instant.ofEpochMilli(timestampSecs * 1000).toString();
      indexableMessage.put("@timestamp", formattedDate);
    }

    return indexableMessage;
  }
  public void indexMessage(Map<String, Object> message) {
    if (client == null) {
      logger.warn("ElasticSearch client is not initialized, attempting to reconnect");
      initializeClient();
      if (client == null) {
        logger.error("Failed to reconnect to ElasticSearch, message will be lost: {}", message);
        return;
      }
    }

    // Prepare message with proper timestamp
    Map<String, Object> indexableMessage = prepareMessageForIndexing(message);

    synchronized (pendingDocuments) {
      pendingDocuments.add(indexableMessage);

      if (pendingDocuments.size() >= BULK_SIZE) {
        flushPendingDocuments();
      }
    }
  }

  public void flushPendingDocuments() {
    if (pendingDocuments.isEmpty()) return;

    List<Map<String, Object>> documents;
    synchronized (pendingDocuments) {
      documents = new ArrayList<>(pendingDocuments);
      pendingDocuments.clear();
    }

    if (documents.isEmpty()) return;

    try {
      BulkRequest.Builder bulkBuilder = new BulkRequest.Builder();

      for (Map<String, Object> doc : documents) {
        String id = doc.get("station_id") + "_" + doc.get("s_no");
        bulkBuilder.operations(op -> op
                .index(idx -> idx
                        .index(WEATHER_INDEX)
                        .id(id)
                        .document(doc)
                )
        );
      }

      BulkResponse response = client.bulk(bulkBuilder.build());
      if (response.errors()) {
        logger.warn("Bulk indexing had errors: {}", response.items().size());
      } else {
        logger.info("Successfully indexed {} documents", documents.size());
      }
    } catch (Exception e) {
      logger.error("Error during bulk indexing of {} documents", documents.size(), e);
      // Return documents to pending queue for retry
      synchronized (pendingDocuments) {
        pendingDocuments.addAll(0, documents);
      }

      if (e instanceof ConnectException || e instanceof ElasticsearchException) {
        logger.info("Connection issue detected, attempting to reconnect");
        initializeClient();
      }
    }
  }

  public void indexFromParquetFiles() {
    logger.info("Starting to index data from Parquet files");
    File archiveDir = new File(ARCHIVE_DIR);
    if (!archiveDir.exists()) {
      logger.warn("Archive directory does not exist: {}", ARCHIVE_DIR);
      return;
    }

    // Find station directories
    File[] stationDirs = archiveDir.listFiles(File::isDirectory);
    if (stationDirs == null || stationDirs.length == 0) {
      logger.warn("No station directories found in archive");
      return;
    }

    int totalFiles = 0;
    int processedFiles = 0;

    for (File stationDir : stationDirs) {
      // Process date directories within each station
      File[] dateDirs = stationDir.listFiles(File::isDirectory);
      if (dateDirs == null) continue;

      for (File dateDir : dateDirs) {
        // Process Parquet files in each date directory
        File[] parquetFiles = dateDir.listFiles(f ->
                f.isFile() && f.getName().endsWith(".parquet"));

        if (parquetFiles == null) continue;
        totalFiles += parquetFiles.length;

        for (File parquetFile : parquetFiles) {
          if (!isValidParquetFile(parquetFile)) {
            logger.warn("Skipping invalid or empty Parquet file: {}", parquetFile.getPath());
            continue;
          }

          try {
            indexParquetFile(parquetFile);
            processedFiles++;
            logger.info("Indexed Parquet file ({}/{}): {}",
                    processedFiles, totalFiles, parquetFile.getPath());
          } catch (IOException e) {
            logger.error("Failed to index Parquet file: {}", parquetFile.getPath(), e);
          }
        }
      }
    }

    // Flush any remaining documents
    flushPendingDocuments();

    logger.info("Completed indexing from Parquet files. Processed {}/{} files",
            processedFiles, totalFiles);
  }

  private boolean isValidParquetFile(File file) {
    if (!file.exists() || file.length() == 0) {
      return false;
    }

    // Check if file is a valid Parquet file
    try {
      Configuration conf = new Configuration();
      Path path = new Path(file.getAbsolutePath());
      FileSystem fs = path.getFileSystem(conf);
      FileStatus status = fs.getFileStatus(path);
      return status.getLen() > 0;
    } catch (Exception e) {
      logger.warn("Error validating Parquet file {}: {}", file.getPath(), e.getMessage());
      return false;
    }
  }

  private void indexParquetFile(File file) throws IOException {
    Configuration conf = new Configuration();
    Path path = new Path(file.getAbsolutePath());

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
            .withConf(conf)
            .build()) {

      // Read all records
      Group group;
      while ((group = reader.read()) != null) {
        try {
          Map<String, Object> message = new HashMap<>();
          message.put("station_id", group.getLong("station_id", 0));
          message.put("s_no", group.getLong("s_no", 0));
          message.put("battery_status", group.getString("battery_status", 0));
          message.put("status_timestamp", group.getLong("status_timestamp", 0));

          Group weatherGroup = group.getGroup("weather", 0);
          Map<String, Object> weather = new HashMap<>();
          weather.put("humidity", weatherGroup.getInteger("humidity", 0));
          weather.put("temperature", weatherGroup.getInteger("temperature", 0));
          weather.put("wind_speed", weatherGroup.getInteger("wind_speed", 0));
          message.put("weather", weather);
          message = prepareMessageForIndexing(message);
          indexMessage(message);
        } catch (Exception e) {
          logger.warn("Error processing record from {}: {}", file.getPath(), e.getMessage());
        }
      }
    }
  }
}