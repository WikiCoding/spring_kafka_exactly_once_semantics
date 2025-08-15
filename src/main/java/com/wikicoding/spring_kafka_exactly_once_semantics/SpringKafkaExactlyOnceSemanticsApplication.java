package com.wikicoding.spring_kafka_exactly_once_semantics;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class SpringKafkaExactlyOnceSemanticsApplication {

    public static void main(String[] args) {
        SpringApplication.run(SpringKafkaExactlyOnceSemanticsApplication.class, args);
    }

}
