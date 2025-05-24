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
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class ElasticsearchIndexer {
  private static final Logger logger = LoggerFactory.getLogger(ElasticsearchIndexer.class);
  private static final String ELASTIC_HOST = System.getenv().getOrDefault("ELASTICSEARCH_HOST", "elasticsearch:9200");
  private static final String WEATHER_INDEX = "weather_data";
  private static final String ARCHIVE_DIR = System.getenv().getOrDefault("ARCHIVE_DIR", "/app/weather_status_archive");
  private static final int MAX_RETRY_ATTEMPTS = 20;
  private static final int RETRY_DELAY_MS = 5000;
  private static final int BULK_SIZE = 100;
  private ElasticsearchClient client;
  private final List<Map<String, Object>> pendingDocuments = new ArrayList<>();
  private final Set<String> processedFiles = ConcurrentHashMap.newKeySet();
  private boolean running = true;

  public static void main(String[] args) {
    ElasticsearchIndexer indexer = new ElasticsearchIndexer();
    try {
      indexer.start();
    } catch (Exception e) {
      logger.error("Fatal error in ElasticsearchIndexer", e);
      // Restart the service after delay
      try {
        Thread.sleep(10000);
        new ElasticsearchIndexer().start();
      } catch (InterruptedException ie) {
        Thread.currentThread().interrupt();
      }
    }
  }

  public void start() {
    // Initialize client and connect to Elasticsearch
    initializeClient();

    // Initial indexing of all existing files
    indexFromParquetFiles();

    // Set up directory monitoring
    startDirectoryMonitoring();
  }

  private void startDirectoryMonitoring() {
    try {
      logger.info("Starting directory monitoring for new Parquet files");
      WatchService watchService = FileSystems.getDefault().newWatchService();

      // Register the parent directory
      java.nio.file.Path archivePath = java.nio.file.Paths.get(ARCHIVE_DIR);
      if (!Files.exists(archivePath)) {
        Files.createDirectories(archivePath);
      }

      archivePath.register(watchService,
              StandardWatchEventKinds.ENTRY_CREATE,
              StandardWatchEventKinds.ENTRY_MODIFY);

      // Also register subdirectories
      registerSubdirectories(watchService, archivePath);

      // Monitor for changes
      while (running) {
        WatchKey key = watchService.poll(10, TimeUnit.SECONDS);
        if (key == null) {
          // No events, periodic check for new files
          indexFromParquetFiles();
          continue;
        }

        for (WatchEvent<?> event : key.pollEvents()) {
          if (event.kind() == StandardWatchEventKinds.ENTRY_CREATE) {
            java.nio.file.Path path = (java.nio.file.Path) event.context();
            java.nio.file.Path fullPath = ((java.nio.file.Path) key.watchable()).resolve(path);

            if (Files.isDirectory(fullPath)) {
              // New directory, register it
              registerSubdirectories(watchService, fullPath);
            } // In startDirectoryMonitoring method, modify the file handling code
            else if (fullPath.toString().endsWith(".parquet")) {
              // New Parquet file - wait a moment to ensure it's fully written
              logger.info("New Parquet file detected: {}", fullPath);

              try {
                // Add delay to allow file to be completely written
                Thread.sleep(5000);

                File parquetFile = fullPath.toFile();
                if (isValidParquetFile(parquetFile)) {
                  indexParquetFile(parquetFile);
                } else {
                  // Add to retry queue instead of failing
                  logger.info("File not ready yet, will retry on next scan: {}", fullPath);
                }
              } catch (Exception e) {
                logger.error("Error processing new Parquet file: {}", fullPath, e);
                // Continue processing other files - don't crash the service
              }
            }
          }
        }

        key.reset();
      }
    } catch (IOException | InterruptedException e) {
      logger.error("Error monitoring directory", e);
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void registerSubdirectories(WatchService watchService, java.nio.file.Path directory) throws IOException {
    Files.walk(directory)
            .filter(Files::isDirectory)
            .forEach(dir -> {
              try {
                dir.register(watchService,
                        StandardWatchEventKinds.ENTRY_CREATE,
                        StandardWatchEventKinds.ENTRY_MODIFY);
                logger.info("Watching directory: {}", dir);
              } catch (IOException e) {
                logger.error("Error registering directory: {}", dir, e);
              }
            });
  }

  private void initializeClient() {
    for (int attempt = 1; attempt <= MAX_RETRY_ATTEMPTS; attempt++) {
      try {
        logger.info("Attempting to connect to ElasticSearch at {} (attempt {}/{})",
                ELASTIC_HOST, attempt, MAX_RETRY_ATTEMPTS);

        String protocol = "http";
        String hostWithoutProtocol = ELASTIC_HOST;
        if (hostWithoutProtocol.startsWith("http://")) {
          hostWithoutProtocol = hostWithoutProtocol.substring(7);
        } else if (hostWithoutProtocol.startsWith("https://")) {
          protocol = "https";
          hostWithoutProtocol = hostWithoutProtocol.substring(8);
        }

        String fullUrl = protocol + "://" + hostWithoutProtocol;
        logger.info("Connecting to Elasticsearch at: {}", fullUrl);

        HttpHost host = HttpHost.create(fullUrl);
        RestClientBuilder builder = RestClient.builder(host);

        builder.setRequestConfigCallback(requestConfigBuilder ->
                requestConfigBuilder
                        .setConnectTimeout(10000)
                        .setSocketTimeout(60000));

        RestClient restClient = builder.build();

        ElasticsearchTransport transport = new RestClientTransport(
                restClient, new JacksonJsonpMapper());

        client = new ElasticsearchClient(transport);

        if (ensureIndexExists()) {
          logger.info("Successfully connected to ElasticSearch at {}", fullUrl);
          return;
        }
      } catch (Exception e) {
        logger.warn("Failed to connect to Elasticsearch (attempt {}/{}): {}",
                attempt, MAX_RETRY_ATTEMPTS, e.getMessage());
        try {
          Thread.sleep(RETRY_DELAY_MS);
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
    logger.error("Failed to connect to Elasticsearch after {} attempts", MAX_RETRY_ATTEMPTS);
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

      // Set number of replicas to 0 to avoid RED status in single-node cluster
      client.indices().putSettings(s -> s
              .index(WEATHER_INDEX)
              .settings(idx -> idx
                      .numberOfReplicas("0")  // Use String "0" instead of int 0
              )
      );
      logger.info("Set number_of_replicas to 0 for index {}", WEATHER_INDEX);

      return true;
    } catch (IOException e) {
      logger.error("Failed to create or verify Elasticsearch index", e);
      return false;
    }
  }

  private void indexFromParquetFiles() {
    logger.info("Scanning for Parquet files in: {}", ARCHIVE_DIR);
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
    int newFiles = 0;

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
          String filePath = parquetFile.getAbsolutePath();

          // Skip already processed files
          if (processedFiles.contains(filePath)) {
            continue;
          }

          if (!isValidParquetFile(parquetFile)) {
            logger.warn("Skipping invalid or empty Parquet file: {}", filePath);
            continue;
          }

          try {
            indexParquetFile(parquetFile);
            processedFiles.add(filePath);
            newFiles++;
            logger.info("Indexed Parquet file: {}", filePath);
          } catch (IOException e) {
            logger.error("Failed to index Parquet file: {}", filePath, e);
          }
        }
      }
    }

    // Flush any remaining documents
    flushPendingDocuments();

    if (newFiles > 0) {
      logger.info("Completed indexing from Parquet files. Indexed {} new files out of {} total",
              newFiles, totalFiles);
    }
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

          // Add proper datetime field
          long timestampSecs = group.getLong("status_timestamp", 0);
          String formattedDate = java.time.Instant.ofEpochMilli(timestampSecs * 1000).toString();
          message.put("@timestamp", formattedDate);

          indexMessage(message);
        } catch (Exception e) {
          logger.warn("Error processing record from {}: {}", file.getPath(), e.getMessage());
        }
      }
    }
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

    synchronized (pendingDocuments) {
      pendingDocuments.add(message);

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
}