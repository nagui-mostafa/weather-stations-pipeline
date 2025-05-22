# weather_producer.bit_cask_server.Dockerfile for weather_producer
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY open_meteo/target/open_meteo-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
