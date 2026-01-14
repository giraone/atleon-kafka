# Reactive Spring Boot Kafka using atleon-kafka

**See [giraone/reactor-kafka](https://github.com/giraone/reactor-kafka) for the original version based on reactor-kafka!!!**

**!!! WORK IN PROGRESS !!!**

A Spring WebFlux project using [Atleon Kafka](https://github.com/atleon/atleon)
for performance and load testing different solutions, and how to use *atleon kafka*.

Basically the topology is

- there is a producer (mode = `produce`)
- there is a processor (mode = `pipe`)
- there is a consumer (mode = `consume`)
- `[optional]:` an additional pipe service that run to support de-duplication based on a (*Redis*) cache (mode = `dedup`)

The application code contains all modes (environment variable `APPLICATION_MODE`) in one application:

- Producer (periodic source, Kafka sink)
  1. Using `source().concatMap(event -> reactiveKafkaProducerTemplate.send(event))` (see [ProduceConcatMapService](src/main/java/com/giraone/kafka/pipeline/service/produce/ProduceConcatMapService.java))
  2. Using `source().flatMap(event -> reactiveKafkaProducerTemplate.send(event))` (see [ProduceFlatMapService](src/main/java/com/giraone/kafka/pipeline/service/produce/ProduceFlatMapService.java))
  3. Using `reactiveKafkaProducerTemplate.send(source())` (see [ProduceSendSourceService](src/main/java/com/giraone/kafka/pipeline/service/produce/ProduceSendSourceService.java))
- Pipe (Kafka source, Kafka sink)
  1. Pipe with `send(receive().map(r -> transform(r)))` (PipeSendReceive)
  2. Pipe with `receive().flatMap(r -> send(transform(r))` (PipeReceiveSend)
  3. Pipe with `receive().groupBy(partition).flatMap(r -> send(transform(r)).sample().concatMap(s -> s.commit())` (PipePartitioned)
  4. Pipe with *exactly-once delivery* (PipeExactlyOnce)
  5. Pipe that performs *De-Duplication*
- Consumer (Kafka source, logger sink)

Solution Pipe 2 and Pipe 3 do not start, when there are older events in the input topic, but no new events arrive!!!

## Setup

### Build and Run

```shell
mvn -Ploki package
dockerize.sh
cd docker

# start all processes
docker-compose up -d

# start only subsystems, e.g. when running Spring Boot services locally and/or to manipulate topics before "topic auto creation" runs 
docker-compose -f docker-compose-subsystems-only.yml up -d
./kafka-create-topics.sh
cd ..
./consume.sh
./pipe.sh  OR  ./dedup.sh
./produce.sh
```

### LOKI

LOKI logging must be activated via Spring profile *loki* (`-Dspring.profiles.active=loki`).

### Kafka

- Broker: `kakfa-1:9092` via [docker-compose.yml](docker/docker-compose.yml)
- Topics: `a1,b1`
- Group-Ids:
  - `pipe-default` and `consume-default` for running locally
  - `pipe-docker` and `consume-docker` for running within docker

### Docker containers

There are 8 containers

- produce
- pipe
- consume
- Kafka Zookeeper
- Kafka Broker
- Redis
- RedisInsight
- Prometheus - metrics collector
- Loki - log storage
- Grafana - metrics visualization

## Redis

```bash
$ curl --request GET http://localhost:9082/api/lookup/k1
v1
$ curl --request PUT --data "v3" http://localhost:9082/api/lookup/k3 --header "Content-Type: text/plain"
true
$ curl http://localhost:9082/api/lookup
k1=v1;k3=v3;k2=v2;
```
## Testing

- For integration testing *Kafka Testcontainers* are used.

## Design decision

### Commit handling

Reactive Kafka supports multiple ways of acknowledging and committing offsets:

1. acknowledging only and **periodic automatic commit** (based on commit interval and/or commit batch size)
2. manual commits and disabling of automatic commit (`.commitInterval(Duration.ZERO)`and `.commitBatchSize(0)`)


## Config

- [KafkaProducerConfig](src/main/java/com/giraone/kafka/pipeline/config/KafkaProducerConfig.java)
- [KafkaConsumerConfig](src/main/java/com/giraone/kafka/pipeline/config/KafkaConsumerConfig.java)
- [application.yml](src/main/resources/application.yml)
- [pom.xml](pom.xml)