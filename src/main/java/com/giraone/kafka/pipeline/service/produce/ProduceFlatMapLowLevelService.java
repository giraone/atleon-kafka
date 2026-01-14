package com.giraone.kafka.pipeline.service.produce;

import com.giraone.kafka.pipeline.config.ApplicationProperties;
import com.giraone.kafka.pipeline.service.CounterService;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Service;

@Service
public class ProduceFlatMapLowLevelService extends AbstractProduceLowLevelService {

    public ProduceFlatMapLowLevelService(
        ApplicationProperties applicationProperties,
        CounterService counterService,
        KafkaSender<String, String> reactiveKafkaProducerTemplate
    ) {
        super(applicationProperties, counterService, reactiveKafkaProducerTemplate);
    }

    //------------------------------------------------------------------------------------------------------------------

    @Override
    public void start() {

        LOGGER.info("STARTING to produce {} events using ProduceFlatMapLowLevelService.", maxNumberOfEvents);
        final long start = System.currentTimeMillis();
        source(applicationProperties.getProduceInterval(), maxNumberOfEvents)
            // A scheduler is needed - a single or parallel(1) is OK
            .publishOn(schedulerForKafkaProduce)
            .flatMap(tuple -> {
                final ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topicOutput, tuple.getT1(), tuple.getT2());
                final KafkaSenderRecord<String, String, String> senderRecord = KafkaSenderRecord.create(producerRecord, tuple.getT1());
                return this.send(senderRecord);
            })
            .doOnError(e -> counterService.logError("ProduceFlatMapLowLevelService failed!", e))
            .subscribe(null, counterService::logMainLoopError, () -> {
                LOGGER.info("Finished producing {} events to {} after {} seconds", maxNumberOfEvents, topicOutput,
                    (System.currentTimeMillis() - start) / 1000L);
                disposeGracefully();
            });
        counterService.logMainLoopStarted(getClass().getSimpleName());
    }
}