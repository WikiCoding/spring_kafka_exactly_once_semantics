package com.wikicoding.spring_kafka_exactly_once_semantics.messages;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.util.UUID;

@Getter
@NoArgsConstructor
@AllArgsConstructor
public class Msg {
    private UUID messageId;
    private String message;

    public Msg(String message) {
        this.messageId = UUID.randomUUID();
        this.message = message;
    }
}
