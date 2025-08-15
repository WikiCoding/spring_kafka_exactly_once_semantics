package com.wikicoding.spring_kafka_exactly_once_semantics.application.services;

import com.wikicoding.spring_kafka_exactly_once_semantics.messages.Msg;
import com.wikicoding.spring_kafka_exactly_once_semantics.models.OutboxModel;
import com.wikicoding.spring_kafka_exactly_once_semantics.repository.OutboxRepository;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class MessageService {
    private final OutboxRepository outboxRepository;

    @Transactional
    public void sendMessage(String message) {
        Msg msg = new Msg(message);
        outboxRepository.save(new OutboxModel(msg.getMessageId(), msg.getMessage(), false));
    }
}
