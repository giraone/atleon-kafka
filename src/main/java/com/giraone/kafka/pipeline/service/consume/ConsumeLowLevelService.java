package com.giraone.kafka.pipeline.service.consume;

import com.giraone.kafka.pipeline.config.ApplicationProperties;
import com.giraone.kafka.pipeline.service.AbstractService;
import com.giraone.kafka.pipeline.service.CounterService;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;

import java.util.Collections;

@Service
public class ConsumeLowLevelService extends AbstractService {

    private final String topicInput;
    private final KafkaReceiver<String, String> reactiveKafkaConsumerTemplate;

    public ConsumeLowLevelService(
        ApplicationProperties applicationProperties,
        KafkaReceiver<String, String> reactiveKafkaConsumerTemplate,
        CounterService counterService
    ) {
        super(applicationProperties, counterService);
        this.topicInput = applicationProperties.getTopicA();
        this.reactiveKafkaConsumerTemplate = reactiveKafkaConsumerTemplate;
    }

    //------------------------------------------------------------------------------------------------------------------

    @Override
    public void start() {

        LOGGER.warn("Start reading from topic \"{}\"", topicInput);
        reactiveKafkaConsumerTemplate.receiveManual(Collections.singleton(topicInput))
            .doOnNext(kafkaReceiverRecord -> this.process(kafkaReceiverRecord.consumerRecord()))
            .doOnNext(kafkaReceiverRecord -> this.logProcessed(kafkaReceiverRecord.consumerRecord()))
            .doOnNext(KafkaReceiverRecord::acknowledge)
            .doOnNext(kafkaReceiverRecord -> this.logAcknowledged(kafkaReceiverRecord.consumerRecord()))
            .doOnError(e -> counterService.logError("ConsumeService failed!", e))
            .subscribe(null, counterService::logMainLoopError);
    }

    protected void process(ConsumerRecord<String, String> consumerRecord) {
        // Simple consume, that only logs
        counterService.logRateReceived(consumerRecord.partition(), consumerRecord.offset());
    }

    protected void logReceived(ConsumerRecord<String, String> consumerRecord) {
        LOGGER.debug("<<< {} {} {} {} {}", consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(), consumerRecord.key(), consumerRecord.value());
    }

    protected void logProcessed(ConsumerRecord<String, String> consumerRecord) {
        LOGGER.debug("°°° {} {} {} {} {}", consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(), consumerRecord.key(), consumerRecord.value());
    }

    private void logAcknowledged(ConsumerRecord<String, String> consumerRecord) {
        LOGGER.debug("### {} {} {} {} {}", consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(), consumerRecord.key(), consumerRecord.value());
    }
}