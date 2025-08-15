package com.wikicoding.spring_kafka_exactly_once_semantics.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.wikicoding.spring_kafka_exactly_once_semantics.messages.Msg;
import com.wikicoding.spring_kafka_exactly_once_semantics.models.ConsumedMessage;
import com.wikicoding.spring_kafka_exactly_once_semantics.repository.ConsumedRecordsRepository;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class ConsumerService {
    private final ObjectMapper objectMapper;
    private final ConsumedRecordsRepository consumedRecordsRepository;

    @Transactional
    @KafkaListener(topics = "${kafka.topic}")
    public void consumeMessage(ConsumerRecord<String, String> consumerRecord, Acknowledgment acknowledgment) throws JsonProcessingException {
        String record = consumerRecord.value();
        log.info("Received record: {}", record);
        Msg msg = objectMapper.readValue(record, Msg.class);

        try {
            log.info("Saving message with id {}", msg.getMessageId());
            consumedRecordsRepository.save(new ConsumedMessage(msg.getMessageId(), msg.getMessage()));
            log.info("Message with id {} saved", msg.getMessageId());
        } catch (DataIntegrityViolationException e) {
            log.info("Message {} already processed, skipping", msg.getMessageId());
        }

        // do something
        log.info("Doing something with the message");

        // at the end
        log.info("Committing offsets...");
        acknowledgment.acknowledge();
    }
}
