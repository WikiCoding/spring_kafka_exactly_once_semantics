package com.wikicoding.spring_kafka_exactly_once_semantics.controllers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.wikicoding.spring_kafka_exactly_once_semantics.application.services.MessageService;
import com.wikicoding.spring_kafka_exactly_once_semantics.dtos.IncomingMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/messages")
@RequiredArgsConstructor
@Slf4j
public class MessagesController {
    private final MessageService messageService;

    @PostMapping
    public ResponseEntity<Object> sendMessage(@RequestBody IncomingMessage incomingMessage) throws JsonProcessingException {
        messageService.sendMessage(incomingMessage.getMessage());
        return ResponseEntity.status(HttpStatus.NO_CONTENT).build();
    }
}
