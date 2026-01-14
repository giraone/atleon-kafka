package com.giraone.kafka.pipeline.cli;

import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.KafkaSenderResult;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import reactor.core.publisher.Flux;

import java.util.Optional;

/**
 * Produce event.
 */
public class ProduceCli {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    private static final String TOPIC = "a1";

    public static void main(String[] args) throws Exception {
        //Step 1) Create Kafka Config for Producer that backs Sender
        KafkaConfigSource kafkaSenderConfig = KafkaConfigSource.useClientIdAsName()
            .with(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS)
            .with(ProducerConfig.CLIENT_ID_CONFIG, ProduceCli.class.getSimpleName())
            .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
            .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        //Step 2) Send some Record values to a hardcoded topic, using values as Record keys
        Flux<ProducerRecord<String,String>> source = Flux.just(
            new ProducerRecord<>(TOPIC, "key1", "test1"),
            new ProducerRecord<>(TOPIC, "key2", "test2")
        );
        try (AloKafkaSender<String, String> sender = AloKafkaSender.create(kafkaSenderConfig)) {
            sender.sendRecords(source)
                .doOnNext(ProduceCli::logSent)
                .blockLast();
        }
        System.exit(0);
    }

    protected static void logSent(KafkaSenderResult<ProducerRecord<String,String>> senderResult ) {
        final Optional<RecordMetadata> recordMetadataOptional = senderResult.recordMetadata();
        if (recordMetadataOptional.isPresent()) {
            final RecordMetadata recordMetadata = recordMetadataOptional.get();
            System.out.println(">>> " + recordMetadata.topic() + " " + recordMetadata.partition() + " " +  recordMetadata.offset());
        } else {
            System.out.println(">>> " + senderResult.failureCause());
        }
    }
}
