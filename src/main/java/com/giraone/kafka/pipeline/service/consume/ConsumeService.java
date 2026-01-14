package com.giraone.kafka.pipeline.service.consume;

import com.giraone.kafka.pipeline.config.ApplicationProperties;
import com.giraone.kafka.pipeline.service.AbstractService;
import com.giraone.kafka.pipeline.service.CounterService;
import io.atleon.core.Alo;
import io.atleon.kafka.AloKafkaReceiver;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;

@Service
public class ConsumeService extends AbstractService {

    private final String topicInput;
    private final AloKafkaReceiver<String, String> reactiveKafkaConsumerTemplate;

    public ConsumeService(
        ApplicationProperties applicationProperties,
        AloKafkaReceiver<String, String> reactiveKafkaConsumerTemplate,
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
        reactiveKafkaConsumerTemplate.receiveAloRecords(topicInput)
            .doOnNext(this::logReceived)
            .publishOn(buildScheduler()) // perform processing on another scheduler
            .doOnNext(this::process)
            .doOnNext(this::logProcessed)
            .consumeAloAndGet(Alo::acknowledge)
            .doOnNext(this::logAcknowledged)
            .doOnError(e -> counterService.logError("ConsumeService failed!", e))
            .subscribe(null, counterService::logMainLoopError);
        counterService.logMainLoopStarted(getClass().getSimpleName());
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