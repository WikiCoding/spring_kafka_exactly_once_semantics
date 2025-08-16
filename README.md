## Configs:

```
kafka.topic=messages-topic

spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.producer.acks=all

spring.kafka.consumer.group-id=messages-group-id
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.listener.ack-mode=manual
spring.kafka.consumer.isolation-level=read_committed
spring.kafka.consumer.auto-offset-reset=latest
```

1. At Spring Kafka to really disable auto offset commits we need these two, 1st disables auto offset commits, 2nd enables manual acks:
```
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.listener.ack-mode=manual
```

2. This `spring.kafka.consumer.isolation-level=read_committed` is needed so consumers only read committed messages
3. This `spring.kafka.producer.acks=all` means we will wait for acks from partition, leader from partition and it's replicas

## Details

With the previous configs we also get idempotence enabled. Therefore, Kafka will keep track of already produced messages and just silently ignore those.
So at `ProducerService.java` is necessary a blocking call to send so we first finish sending the message and just then save it.
```java
kafkaTemplate.send(record).get(); // blocking call and making use of producer enabled idempotence that will reject duplicates silently
markMessageAsProcessed(outbox);
```
If the save fails after the succeeded send, no problem, on the next retry it will not end-up duplicating the message due to the producer idempotency. This can't be async because then we'll end up provoking race condition between the send and the db save.

For safety at the consumer side, it will try to save the new record received, if it was processed already the save will fail and we cary on committing the offsets.
If the additional processing needs another operation that changes a database change, then it's secured via the `@Transactional` annotation but we might want to make sure that in that case we catch the fail and don't let the offset commit happen.
