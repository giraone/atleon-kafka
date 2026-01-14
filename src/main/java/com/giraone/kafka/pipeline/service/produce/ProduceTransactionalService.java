package com.giraone.kafka.pipeline.service.produce;

import com.giraone.kafka.pipeline.config.ApplicationProperties;
import com.giraone.kafka.pipeline.service.CounterService;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

@Service
public class ProduceTransactionalService extends AbstractProduceLowLevelService {

    public ProduceTransactionalService(
        ApplicationProperties applicationProperties,
        CounterService counterService,
        KafkaSender<String, String> reactiveKafkaProducerTemplate
    ) {
        super(applicationProperties, counterService, reactiveKafkaProducerTemplate);
    }

    //------------------------------------------------------------------------------------------------------------------

    @Override
    public void start() {

        LOGGER.info("STARTING to produce {} events using ProduceTransactionalService.", maxNumberOfEvents);
        final long start = System.currentTimeMillis();
        final Flux<Flux<KafkaSenderRecord<String, String, String>>> source = source(applicationProperties.getProduceInterval(), maxNumberOfEvents)
            .buffer(2) // collect a list of n events and send these n events transactionally
            .map(list -> Flux.fromIterable(list)
                .map(tuple -> {
                    final ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topicOutput, tuple.getT1(), tuple.getT2());
                    return KafkaSenderRecord.create(producerRecord, tuple.getT1());
                }));
        reactiveKafkaProducerTemplate.sendTransactional(source)
            .doOnNext(senderResult -> counterService.logRateSent(senderResult.recordMetadata().get().partition(), senderResult.recordMetadata().get().offset()))
            .doOnError(e -> counterService.logError("ProduceService failed!", e))
            .subscribe(null, counterService::logMainLoopError, () -> {
                LOGGER.info("Finished producing {} events to {} after {} seconds", maxNumberOfEvents, topicOutput,
                    (System.currentTimeMillis() - start) / 1000L);
                disposeGracefully();
            });
        counterService.logMainLoopStarted(getClass().getSimpleName());
    }
}