package com.giraone.kafka.pipeline.service.pipe;

import com.giraone.kafka.pipeline.config.ApplicationProperties;
import com.giraone.kafka.pipeline.service.CounterService;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.AloKafkaSender;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;

@Service
public class PipePartitionedService extends AbstractPipeService {

    public PipePartitionedService(
        ApplicationProperties applicationProperties,
        CounterService counterService,
        AloKafkaSender<String, String> reactiveKafkaProducerTemplate,
        AloKafkaReceiver<String, String> reactiveKafkaConsumerTemplate

    ) {
        super(applicationProperties, counterService, reactiveKafkaProducerTemplate, reactiveKafkaConsumerTemplate);
    }

    //------------------------------------------------------------------------------------------------------------------

    @Override
    public void start() {

        LOGGER.info("Assembly of {}", this.getClass().getSimpleName());
        int partitionCount = 8;
        this.receive()
            // group by partition to guarantee ordering
            .groupBy(ConsumerRecord::partition, partitionCount)
            .flatMapAlo(partitionFlux ->
                // See https://projectreactor.io/docs/kafka/release/reference/ - chapter 5.12
                partitionFlux.publishOn(buildScheduler())
                    // perform the pipe task
                    .concatMap(this::process)
                    // send result to target topic
                    .concatMap(this::send)
            )
            // log any error
            .doOnError(e -> counterService.logError("PipePartitionedService failed!", e))
            // subscription main loop - restart on unhandled errors
            .subscribe(null, this::restartMainLoopOnError);
        counterService.logMainLoopStarted(getClass().getSimpleName());
    }
}