package com.ynova.marketsurveillance;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class TradeKafkaProducer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TradeKafkaProducer.class);
    private static final String TOPIC = "trades";

    private final KafkaProducer<String, String> producer;

    public TradeKafkaProducer() {
        Properties props = new Properties();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");


        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());


        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");

        this.producer = new KafkaProducer<>(props);
    }


    public void send(String symbol, String tradeJson) {
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, symbol, tradeJson);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Error enviando a Kafka: {}", exception.getMessage());
            }
        });
    }

    @Override
    public void close() {
        producer.flush();
        producer.close();
    }
}
