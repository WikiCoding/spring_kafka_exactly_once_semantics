package com.wikicoding.spring_kafka_exactly_once_semantics.repository;

import com.wikicoding.spring_kafka_exactly_once_semantics.models.ConsumedMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface ConsumedRecordsRepository extends JpaRepository<ConsumedMessage, UUID> {
}
