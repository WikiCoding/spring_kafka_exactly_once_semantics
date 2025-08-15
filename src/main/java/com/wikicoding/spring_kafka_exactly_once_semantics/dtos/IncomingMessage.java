package com.wikicoding.spring_kafka_exactly_once_semantics.dtos;

import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public class IncomingMessage {
    private String message;
}
