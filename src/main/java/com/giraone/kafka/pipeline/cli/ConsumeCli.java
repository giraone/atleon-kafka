package com.giraone.kafka.pipeline.cli;

import io.atleon.core.Alo;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.KafkaSenderResult;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import reactor.core.publisher.Flux;

import java.util.Optional;
import java.util.function.Function;

/**
 * Consume event.
 */
public class ConsumeCli {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    private static final String TOPIC = "a1";

    public static void main(String[] args) throws Exception {

        // Step 1) Create Kafka Config for Consumer
        KafkaConfigSource kafkaReceiverConfig = KafkaConfigSource.useClientIdAsName()
            .with(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS)
            .with(CommonClientConfigs.CLIENT_ID_CONFIG, ConsumeCli.class.getSimpleName())
            .with(ConsumerConfig.GROUP_ID_CONFIG, ConsumeCli.class.getSimpleName())
            .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest") // earliest
            .with(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName())
            .with(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // Step 2) Subscribe endless to the topic.
        AloKafkaReceiver.<String, String>create(kafkaReceiverConfig)
            .receiveAloRecords(TOPIC)
            .doOnNext(ConsumeCli::logReceived)
            .consumeAloAndGet(Alo::acknowledge)
            .doOnNext(ConsumeCli::logConsumed)
            .blockLast();

        System.exit(0);
    }

    protected static void logReceived(ConsumerRecord<String,String> consumerRecord ) {
        System.out.println("<<< " + consumerRecord.topic() + " " + consumerRecord.partition() + " " +  consumerRecord.offset()
            + " " + consumerRecord.key() + " " +  consumerRecord.value());
    }

    protected static void logConsumed(ConsumerRecord<String,String> consumerRecord ) {
        System.out.println("°°° " + consumerRecord.topic() + " " + consumerRecord.partition() + " " +  consumerRecord.offset()
            + " " + consumerRecord.key() + " " +  consumerRecord.value());
    }
}
