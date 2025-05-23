# ---------- Build stage ----------
FROM maven:3.9.6-eclipse-temurin-21 AS builder
WORKDIR /app

# Copy sources
COPY weather_producer/pom.xml .
COPY weather_producer/src ./src

# Compile and package
RUN mvn clean package -DskipTests

# ---------- Runtime stage ----------
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY --from=builder /app/target/weather_producer-*.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]