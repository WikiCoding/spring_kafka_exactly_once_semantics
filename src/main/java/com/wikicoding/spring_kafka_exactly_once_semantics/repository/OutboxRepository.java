package com.wikicoding.spring_kafka_exactly_once_semantics.repository;

import com.wikicoding.spring_kafka_exactly_once_semantics.models.OutboxModel;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface OutboxRepository extends JpaRepository<OutboxModel, UUID> {
    Iterable<OutboxModel> findAllByProcessed(boolean processed);
}
