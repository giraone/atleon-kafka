package com.giraone.kafka.pipeline.service.pipe;

import com.giraone.kafka.pipeline.config.ApplicationProperties;
import com.giraone.kafka.pipeline.service.AbstractService;
import com.giraone.kafka.pipeline.service.CounterService;
import io.atleon.core.Alo;
import io.atleon.core.AloFlux;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaSenderResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.SenderRecord;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Locale;

public abstract class AbstractPipeService extends AbstractService {

    protected static final Logger LOGGER = LoggerFactory.getLogger(AbstractPipeService.class);

    private final AloKafkaSender<String, String> reactiveKafkaProducerTemplate;
    private final AloKafkaReceiver<String, String> reactiveKafkaConsumerTemplate;
    protected final String topicInput;
    protected final String topicOutput;
    protected final Duration delay; // How long does the pure processing take?
    protected final Retry retry;

    public AbstractPipeService(ApplicationProperties applicationProperties,
                               CounterService counterService,
                               AloKafkaSender<String, String> reactiveKafkaProducerTemplate,
                               AloKafkaReceiver<String, String> reactiveKafkaConsumerTemplate
    ) {
        super(applicationProperties, counterService);
        this.reactiveKafkaProducerTemplate = reactiveKafkaProducerTemplate;
        this.reactiveKafkaConsumerTemplate = reactiveKafkaConsumerTemplate;
        this.topicInput = applicationProperties.getTopicA();
        this.topicOutput = applicationProperties.getTopicB();
        this.delay = applicationProperties.getProcessingTime();
        this.retry = applicationProperties.getConsumer().getRetrySpecification().toRetry();
    }

    protected abstract void start();

    protected String getTopicInput() {
        return topicInput;
    }

    protected String getTopicOutput() {
        return topicOutput;
    }

    @Override
    public void run(String... args) {

        if (!(applicationProperties.getMode() + "Service").equalsIgnoreCase(this.getClass().getSimpleName())) {
            return;
        }
        LOGGER.info("STARTING {}", this.getClass().getSimpleName());
        this.start();
    }

    /**
     * The pipeline task, that may take some time (defined by APPLICATION_PROCESSING_TIME) for processing an input.
     */
    protected Mono<SenderRecord<String, String, Long>> process(ConsumerRecord<String, String> inputRecord) {
        return Mono.delay(applicationProperties.getProcessingTime())
            .map(ignored -> coreProcess(inputRecord.value()))
            // pass receiverOffset as correlation metadata to commit on send
            .map(outputValue -> SenderRecord.create(new ProducerRecord<>(getTopicOutput(), inputRecord.key(), outputValue), inputRecord.offset()));
    }

    /**
     * The core pipeline task, without the event metadata (message key) and without additional waiting time.
     * Here a simple convert toUpperCase.
     */
    protected String coreProcess(String input) {
        counterService.logRateProcessed();
        return input.toUpperCase(Locale.ROOT);
    }

    protected AloFlux<ConsumerRecord<String, String>> receive() {
        return reactiveKafkaConsumerTemplate.receiveAloRecords(topicInput)
            // TODO
            //.retryWhen(applicationProperties.getConsumer().getRetrySpecification().toRetry())
            .doOnNext(this::logReceived);
    }

    protected AloFlux<ConsumerRecord<String, String>> receive2() {
        return reactiveKafkaConsumerTemplate.receiveAloRecords(topicInput)
            .doOnNext(this::logReceived);
    }

    protected Mono<KafkaSenderResult<ProducerRecord<String, String>>> send(ProducerRecord<String, String> producerRecord) {
        return reactiveKafkaProducerTemplate.sendRecord(producerRecord)
            .doOnNext(this::logSent);
    }

    protected void logSent(KafkaSenderResult<ProducerRecord<String, String>> senderResult) {

        final int partition = senderResult.recordMetadata().get().partition();
        final long offset = senderResult.recordMetadata().get().offset();
        counterService.logRateSent(partition, offset);
    }

    protected void logCommited(KafkaSenderResult<ProducerRecord<String, String>> senderResult) {

        final int partition = senderResult.correlationMetadata().partition();
        //final long offset = senderResult.correlationMetadata().offset();
        counterService.logRateCommitted(partition, 0);
    }
}
