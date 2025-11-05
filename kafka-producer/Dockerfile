# Build stage
FROM maven:3.9-eclipse-temurin-21-alpine AS build

WORKDIR /app

# Copy pom.xml and download dependencies (cache layer)
COPY pom.xml .
RUN mvn dependency:go-offline -B

# Copy source code and build
COPY src ./src
RUN mvn clean package -DskipTests

# Release stage
FROM eclipse-temurin:21-jre-alpine AS release

WORKDIR /app

# Copy the built JAR from build stage
COPY --from=build /app/target/kafkaproducer-*.jar /app/kafkaproducer.jar

# Run the application
ENTRYPOINT ["java", "-jar", "/app/kafkaproducer.jar"]