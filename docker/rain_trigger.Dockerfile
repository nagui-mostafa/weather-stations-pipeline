# rain_trigger.bit_cask_server.Dockerfile for rain_trigger
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY rain_trigger/target/rain_trigger-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
