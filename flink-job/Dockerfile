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
FROM flink:2.1.0-scala_2.12-java21 AS release

WORKDIR /opt/flink/usrlib

COPY --from=build --chown=flink:flink /app/target/flink-*.jar /opt/flink/usrlib/job.jar

ENTRYPOINT ["/docker-entrypoint.sh"]