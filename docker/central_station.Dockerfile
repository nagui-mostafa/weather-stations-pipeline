FROM maven:3.9.4-eclipse-temurin-21 as builder
WORKDIR /app
COPY central_station/pom.xml .
COPY central_station/src ./src
RUN mvn clean package -DskipTests

# Runtime image
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY --from=builder /app/target/central_station-*.jar app.jar
CMD ["java", "-jar", "app.jar"]
