# Builder stage
FROM maven:3.9.4-eclipse-temurin-21 as builder
WORKDIR /app
COPY elasticsearch_indexer/pom.xml .
COPY elasticsearch_indexer/src ./src
RUN mvn clean package -DskipTests

# Runtime image
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY --from=builder /app/target/elasticsearch_indexer-*.jar /app/elasticsearch_indexer.jar
CMD ["java", "-jar", "/app/elasticsearch_indexer.jar"]