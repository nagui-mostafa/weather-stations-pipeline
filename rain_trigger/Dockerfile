# Dockerfile for rain_trigger
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY target/rain_trigger-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
