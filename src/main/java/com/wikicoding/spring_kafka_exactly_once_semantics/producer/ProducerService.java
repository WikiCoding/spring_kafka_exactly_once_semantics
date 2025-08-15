package com.wikicoding.spring_kafka_exactly_once_semantics.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.wikicoding.spring_kafka_exactly_once_semantics.messages.Msg;
import com.wikicoding.spring_kafka_exactly_once_semantics.models.OutboxModel;
import com.wikicoding.spring_kafka_exactly_once_semantics.repository.OutboxRepository;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutionException;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProducerService {
    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    @Value("${kafka.topic}")
    private String topic;

    @Scheduled(fixedRate = 2000)
    @Transactional
    public void produceMessages() throws JsonProcessingException, ExecutionException, InterruptedException {
        log.debug("Finding not processed messages");
        Iterable<OutboxModel> messages = outboxRepository.findAllByProcessed(false);

        for (OutboxModel outbox : messages) {
            log.info("Processing message id {}", outbox.getMessageId());
            Msg msg = new Msg(outbox.getMessageId(), outbox.getMessage());

            String out = objectMapper.writeValueAsString(msg);

            ProducerRecord<String, String> record = new ProducerRecord<>(topic, out);
            log.info("Sending message {}", out);

            kafkaTemplate.send(record).get(); // blocking call and making use of producer enabled idempotence that will reject duplicates silently

            markMessageAsProcessed(outbox);
        }
    }

    protected void markMessageAsProcessed(OutboxModel outbox) {
        log.debug("Marking message id {} as processed", outbox.getMessageId());
        outbox.setProcessed(true);
        outboxRepository.save(outbox);
        log.info("Marking message id {} as processed", outbox.getMessageId());
    }

    // this makes it At Least Once and requires an Idempotent Consumer.
//            CompletableFuture<SendResult<String, String>> sendResult = kafkaTemplate.send(record);
//
//            sendResult.whenCompleteAsync((result, error) -> {
//                if (error != null) {
//                    log.error("Error while sending record to topic", error);
//                    // the message is never turned as processed so it will retry on the next run
//                    return;
//                }
//
//                markMessageAsProcessed(outbox);
//            });
}
