package com.airtel.kafka.dlq.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import com.airtel.kafka.dlq.consumer.analysis.DlqMessageAnalyzer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class DlqConsumer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(DlqConsumer.class);

    private final KafkaConsumer<String, String> consumer;
    private final DlqMessageAnalyzer analyzer = new DlqMessageAnalyzer();

    public DlqConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, getConfig("dlq.kafka.bootstrap.servers", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, getConfig("dlq.kafka.consumer.group-id", "kafka_dlq_consumer_group"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(getConfig("dlq.kafka.topic", "air_feast_uat")));
    }

    public void start() {
        log.info("Consuming DLQ messages");
        while (!Thread.currentThread().isInterrupted()) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
            for (ConsumerRecord<String, String> record : records) {
                log.info("Received DLQ message: topic={}, partition={}, offset={}, key={}",
                        record.topic(), record.partition(), record.offset(), record.key());
                analyzer.analyze(record.value());
            }
        }
    }

    public DlqMessageAnalyzer getAnalyzer() {
        return analyzer;
    }

    @Override
    public void close() {
        analyzer.printSummary();
        consumer.close();
        log.info("Kafka DLQ consumer stopped");
    }

    private static String getConfig(String key, String defaultValue) {
        String value = System.getProperty(key);
        if (value == null || value.isBlank()) {
            value = System.getenv(key.replace('.', '_').toUpperCase());
        }
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
