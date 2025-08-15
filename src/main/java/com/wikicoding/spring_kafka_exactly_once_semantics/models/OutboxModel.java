package com.wikicoding.spring_kafka_exactly_once_semantics.models;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.UUID;

@Entity
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OutboxModel {
    @Id
    private UUID messageId;
    private String message;
    private boolean processed;
}
