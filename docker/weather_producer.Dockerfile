# weather_producer.bit_cask_server.Dockerfile for weather_producer
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY weather_producer/target/weather_producer-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
