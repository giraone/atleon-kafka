# Outcome

- 1: SendReceive
  - Produce: scheduler=reactor.core.scheduler.ImmediateScheduler@5ce33a58, stopOnError=true, maxInFlight=1, closeTimeout=PT2562047788015H12M55.807S,
    acks=all, batch.size=16384, delivery.timeout.ms=null, request.timeout.ms=null, enable.idempotence=null, transactional.id=null
  - Consume: commitInterval=PT5S, commitBatchSize=0, commitRetryInterval=PT0.5S, partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor,
    session.timeout.ms=null, max.poll.interval.ms=30000, max.poll.records=500


| Mode        | Partitions | Settings |   Result (OPS ) |
|:------------|-----------:|----------|----------------:|
| SendReceive |          1 |          |             664 |
| SendReceive |          8 |          |                 |
| Partitioned |          1 |          |             647 |
| Partitioned |          8 |          |             647 |

# Threads

## Produce 

```
2023-03-29T20:39:24.481+02:00  INFO 12548 --- [     parallel-6] c.g.k.pipeline.service.ProduceService    : >>> k=1680115682/v=1680115164481
2023-03-29T20:39:24.486+02:00  INFO 12548 --- [ad | producer-1] c.g.k.pipeline.service.ProduceService    :   > k=1680115682/t=topic-1/p=3/o=1927
2023-03-29T20:39:24.496+02:00  INFO 12548 --- [     parallel-7] c.g.k.pipeline.service.ProduceService    : >>> k=1680115683/v=1680115164496
2023-03-29T20:39:24.501+02:00  INFO 12548 --- [ad | producer-1] c.g.k.pipeline.service.ProduceService    :   > k=1680115683/t=topic-1/p=1/o=1870
2023-03-29T20:39:24.511+02:00  INFO 12548 --- [     parallel-8] c.g.k.pipeline.service.ProduceService    : >>> k=1680115684/v=1680115164511
2023-03-29T20:39:24.516+02:00  INFO 12548 --- [ad | producer-1] c.g.k.pipeline.service.ProduceService    :   > k=1680115684/t=topic-1/p=3/o=1928
2023-03-29T20:39:24.527+02:00  INFO 12548 --- [     parallel-9] c.g.k.pipeline.service.ProduceService    : >>> k=1680115685/v=1680115164527
2023-03-29T20:39:24.531+02:00  INFO 12548 --- [ad | producer-1] c.g.k.pipeline.service.ProduceService    :   > k=1680115685/t=topic-1/p=2/o=1852
2023-03-29T20:39:24.543+02:00  INFO 12548 --- [     parallel-2] c.g.k.pipeline.service.ProduceService    : >>> k=1680115686/v=1680115164543
2023-03-29T20:39:24.548+02:00  INFO 12548 --- [ad | producer-1] c.g.k.pipeline.service.ProduceService    :   > k=1680115686/t=topic-1/p=2/o=1853
2023-03-29T20:39:24.558+02:00  INFO 12548 --- [     parallel-3] c.g.k.pipeline.service.ProduceService    : >>> k=1680115687/v=1680115164558
2023-03-29T20:39:24.563+02:00  INFO 12548 --- [ad | producer-1] c.g.k.pipeline.service.ProduceService    :   > k=1680115687/t=topic-1/p=2/o=1854
2023-03-29T20:39:24.574+02:00  INFO 12548 --- [     parallel-4] c.g.k.pipeline.service.ProduceService    : >>> k=1680115688/v=1680115164574
2023-03-29T20:39:24.577+02:00  INFO 12548 --- [ad | producer-1] c.g.k.pipeline.service.ProduceService    :   > k=1680115688/t=topic-1/p=1/o=1871
2023-03-29T20:39:24.589+02:00  INFO 12548 --- [     parallel-5] c.g.k.pipeline.service.ProduceService    : >>> k=1680115689/v=1680115164589

```

## Pipe

- 1 partition,  pre-fill, only pipe is running == Max-OPS = 632 ops
- 4 partitions, pre-fill, only pipe is running == Max-OPS = 615 ops

```
2023-03-29T20:39:24.417+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   : >>> k=1680115676/v=1680115164388
2023-03-29T20:39:24.417+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   :   > t=topic-1/p=0/o=topic-1-0@2027
2023-03-29T20:39:24.417+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   : <<< 1680115676=1680115164388
2023-03-29T20:39:24.420+02:00  INFO 4484 --- [ad | producer-1] c.g.k.pipeline.service.PipeService   :   < k=1926/t=topic-2/p=3/o=2522
2023-03-29T20:39:24.421+02:00  INFO 4484 --- [ad | producer-1] c.g.k.pipeline.service.PipeService   :   < k=1850/t=topic-2/p=2/o=2359
2023-03-29T20:39:24.421+02:00  INFO 4484 --- [ad | producer-1] c.g.k.pipeline.service.PipeService   :   < k=2027/t=topic-2/p=0/o=2642
2023-03-29T20:39:24.482+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   : >>> k=1680115679/v=1680115164435
2023-03-29T20:39:24.482+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   :   > t=topic-1/p=2/o=topic-1-2@1851
2023-03-29T20:39:24.482+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   : <<< 1680115679=1680115164435
2023-03-29T20:39:24.482+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   : >>> k=1680115677/v=1680115164404
2023-03-29T20:39:24.482+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   :   > t=topic-1/p=1/o=topic-1-1@1869
2023-03-29T20:39:24.482+02:00  INFO 4484 --- [afka-pipe-1] c.g.k.pipeline.service.PipeService   : <<< 1680115677=1680115164404
```

## Consume

```
2023-03-29T20:44:06.719+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    :   > t=topic-2/p=0/o=topic-2-0@2639
2023-03-29T20:44:06.719+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    : >>> k=1680115672/v=1680115164327
2023-03-29T20:44:06.720+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    :   > t=topic-2/p=0/o=topic-2-0@2640
2023-03-29T20:44:06.720+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    : >>> k=1680115673/v=1680115164342
2023-03-29T20:44:06.720+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    :   > t=topic-2/p=0/o=topic-2-0@2641
2023-03-29T20:44:06.720+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    : >>> k=1680115676/v=1680115164388
2023-03-29T20:44:06.720+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    :   > t=topic-2/p=0/o=topic-2-0@2642
2023-03-29T20:44:06.720+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    : >>> k=1680115678/v=1680115164419
2023-03-29T20:44:06.720+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    :   > t=topic-2/p=0/o=topic-2-0@2643
2023-03-29T20:44:06.720+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    : >>> k=1680115680/v=1680115164450
2023-03-29T20:44:06.721+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    :   > t=topic-2/p=0/o=topic-2-0@2644
2023-03-29T20:44:06.721+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    : >>> k=1680115681/v=1680115164466
2023-03-29T20:44:06.721+02:00  INFO 4112 --- [kafka-consume-1] c.g.k.pipeline.service.ConsumeService    :   > t=topic-2/p=0/o=topic-2-0@2645
```