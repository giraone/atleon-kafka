package com.giraone.kafka.pipeline.config;

import com.giraone.kafka.pipeline.config.properties.KafkaConsumerProperties;
import com.giraone.kafka.pipeline.config.properties.KafkaProducerProperties;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.StickyAssignor;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaProducerConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaProducerConfig.class);

    public KafkaProducerConfig(ApplicationProperties applicationProperties) {
        if (applicationProperties.getMode().startsWith(ApplicationProperties.MODE_PRODUCE)) {
            LOGGER.info("Output topic of service PRODUCE = {}.", applicationProperties.getTopicA());
        } else if (applicationProperties.getMode().startsWith(ApplicationProperties.MODE_PIPE)) {
            LOGGER.info("Output topic of service PIPE = {}.", applicationProperties.getTopicB());
        }
    }

    // TODO: Threads
    // https://stackoverflow.com/a/69904417 : ...a single producer instance across threads will generally be faster...
    //        if (ApplicationProperties.MODE_PRODUCE.equals(applicationProperties.getMode())) {
    //            final int threads = Runtime.getRuntime().availableProcessors() - 1;
    //            final Scheduler scheduler = Schedulers.newParallel("parallel",threads);
    //            ret.scheduler(scheduler); // the producer should be as fast (parallel) as possible
    //            LOGGER.info("Producer running with {} parallel threads", threads);
    //        }

    @Bean
    public AloKafkaSender<String, String> buildKafkaSender(ApplicationProperties applicationProperties) {
        final KafkaProducerProperties producerProperties = applicationProperties.getProducer();
        KafkaConfigSource configSource = KafkaConfigSource.unnamed();
        configSource = configSource
            .withBootstrapServers(applicationProperties.getBootstrapServers())
            .withClientId(applicationProperties.getMode())
            .withKeySerializer(StringSerializer.class)
            .withValueSerializer(StringSerializer.class)
            .with(ProducerConfig.ACKS_CONFIG, producerProperties.getAcks())
            .with(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(producerProperties.getBatchSize()))
            // to keep ordering, prevent duplicate messages (and avoid data loss)
            .with(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);

        if (applicationProperties.getMode().endsWith("Transactional")) {
            final String transactionalId = "PipeTxn";
            LOGGER.info("TRANSACTIONS: transactionalId={}", transactionalId);
            configSource.with(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
            configSource.with(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        }

        return configSource.as(AloKafkaSender::create);
    }

    @Bean
    public KafkaSender<String, String> kafkaSender(ApplicationProperties applicationProperties) {

        final KafkaProducerProperties producerProperties = applicationProperties.getProducer();
        KafkaSenderOptions.Builder<String, String> senderBuilder = KafkaSenderOptions.<String, String>newBuilder()
            .producerProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, applicationProperties.getBootstrapServers())
            .producerProperty(ProducerConfig.CLIENT_ID_CONFIG, applicationProperties.getMode())
            .producerProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
            .producerProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
            .producerProperty(ProducerConfig.ACKS_CONFIG, producerProperties.getAcks())
            .producerProperty(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(producerProperties.getBatchSize()))
            // to keep ordering, prevent duplicate messages (and avoid data loss)
            .producerProperty(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);

        if (applicationProperties.getMode().endsWith("Transactional")) {
            final String transactionalId = "PipeTxn";
            LOGGER.info("TRANSACTIONS: transactionalId={}", transactionalId);
            senderBuilder = senderBuilder
                .producerProperty(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId)
                .producerProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        }

        return KafkaSender.create(senderBuilder.build());
    }
}