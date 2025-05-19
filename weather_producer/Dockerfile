# Dockerfile for weather_producer
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY target/weather_producer-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
