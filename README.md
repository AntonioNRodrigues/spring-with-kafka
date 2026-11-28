# spring-with-kafka

Spring Boot application that configures a Kafka producer backed by PostgreSQL and Spring Data JPA.

## Requirements

- JDK 25
- Maven 3.9 or newer
- Docker with Compose for running the application locally

## Build and test

Run the full test suite:

```shell
mvn clean test
```

Build the executable jar:

```shell
mvn clean package
```

## Run locally

Start PostgreSQL and Kafka from `compose.yaml`, then run the application:

```shell
docker compose up -d
mvn spring-boot:run
```

Alternatively, run the packaged application:

```shell
mvn clean package
java -jar target/spring-kafka-0.0.1-SNAPSHOT.jar
```

Spring Boot's Docker Compose support starts the services automatically when they are not already running.
