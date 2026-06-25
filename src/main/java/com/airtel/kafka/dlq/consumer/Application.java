package com.airtel.kafka.dlq.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Application {

    private static final Logger log = LoggerFactory.getLogger(Application.class);

    public static void main(String[] args) {
        log.info("Starting Kafka DLQ Consumer");
        DlqConsumer consumer = new DlqConsumer();
        Runtime.getRuntime().addShutdownHook(new Thread(consumer::close));
        consumer.start();
    }
}
