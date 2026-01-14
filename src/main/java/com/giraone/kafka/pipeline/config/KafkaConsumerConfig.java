package com.giraone.kafka.pipeline.config;

import com.giraone.kafka.pipeline.config.properties.KafkaConsumerProperties;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.StickyAssignor;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaConsumerConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    public KafkaConsumerConfig(ApplicationProperties applicationProperties) {
        LOGGER.info("Mode = {}", applicationProperties.getMode());

        if (applicationProperties.getMode().startsWith(ApplicationProperties.MODE_PIPE)) {
            LOGGER.info("GroupId of service PIPE is = {}.", applicationProperties.getConsumer().getGroupId());
            LOGGER.info("Input topic of service PIPE = {}.", applicationProperties.getTopicA());
        } else if (applicationProperties.getMode().startsWith(ApplicationProperties.MODE_CONSUME)) {
            LOGGER.info("GroupId of service CONSUME = {}.", applicationProperties.getConsumer().getGroupId());
            LOGGER.info("Input topic of service CONSUME = {}.", applicationProperties.getTopicB());
        } else {
            LOGGER.info("Service PRODUCE has no input topic.");
        }
    }

    // TODO: Metrics
    //    final ReceiverOptions<String, String> ret = basicReceiverOptions
    //        .consumerListener(new MicrometerConsumerListener(meterRegistry)) // we want standard Kafka metrics

    @Bean
    public AloKafkaReceiver<String, String> aloKafkaReceiver(ApplicationProperties applicationProperties) {
        final KafkaConsumerProperties consumerProperties = applicationProperties.getConsumer();
        KafkaConfigSource configSource = KafkaConfigSource.unnamed();
        configSource = configSource
            .withBootstrapServers(applicationProperties.getBootstrapServers())
            .withClientId(applicationProperties.getMode())
            // Group ID depends on the "mode"
            .withConsumerGroupId(consumerProperties.getGroupId())
            .withConsumerPartitionAssignor(StickyAssignor.class)
            .withKeyDeserializer(StringDeserializer.class)
            .withValueDeserializer(StringDeserializer.class)
            .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, consumerProperties.getAutoOffsetReset())
            // Poll properties
            .with(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumerProperties.getMaxPollRecords())
            .with(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) consumerProperties.getMaxPollInterval().toMillis())
            // Fetch properties
            .with(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, consumerProperties.getFetchMaxBytes())
            .with(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, consumerProperties.getMaxPartitionFetchBytes())
            .with(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, (int) consumerProperties.getFetchMaxWaitMs().toMillis());

        if (applicationProperties.getMode().endsWith("ExactlyOnce")) {
            configSource = configSource.with(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        }

        return configSource.as(AloKafkaReceiver::create);
    }

    @Bean
    public KafkaReceiver<String, String> kafkaReceiver(ApplicationProperties applicationProperties) {

        final KafkaConsumerProperties consumerProperties = applicationProperties.getConsumer();
        KafkaReceiverOptions.Builder<String, String> receiverBuilder = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, applicationProperties.getBootstrapServers())
            .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, applicationProperties.getMode())
            .consumerProperty(ConsumerConfig.GROUP_ID_CONFIG, consumerProperties.getGroupId())
            .consumerProperty(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, StickyAssignor.class.getName())
            .consumerProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .consumerProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .consumerProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, consumerProperties.getAutoOffsetReset())
            // Poll properties
            .consumerProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumerProperties.getMaxPollRecords())
            .consumerProperty(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) consumerProperties.getMaxPollInterval().toMillis())
            // Fetch properties
            .consumerProperty(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, consumerProperties.getFetchMaxBytes())
            .consumerProperty(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, consumerProperties.getMaxPartitionFetchBytes())
            .consumerProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, (int) consumerProperties.getFetchMaxWaitMs().toMillis());

        if (applicationProperties.getMode().endsWith("ExactlyOnce")) {
            receiverBuilder = receiverBuilder.consumerProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        }

        return KafkaReceiver.create(receiverBuilder.build());
    }
}