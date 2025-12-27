package com.ammar.aisingestservice.service;

import com.ammar.aisingestservice.config.AppProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaAisPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AppProperties props;
    private final ObjectMapper mapper;

    public KafkaAisPublisher(KafkaTemplate<String, String> kafkaTemplate, AppProperties props, ObjectMapper mapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
        this.mapper = mapper;
    }

    public void publishPosition(String mmsiKey, Object event) {
        publish(props.getKafka().getTopics().getPosition(), mmsiKey, event);
    }

    public void publishStatic(String mmsiKey, Object event) {
        publish(props.getKafka().getTopics().getStaticTopic(), mmsiKey, event);
    }

    private void publish(String topic, String key, Object event) {
        try {
            String json = mapper.writeValueAsString(event);
            kafkaTemplate.send(topic, key, json);
        } catch (Exception e) {
            throw new RuntimeException("Failed to publish to Kafka topic=" + topic, e);
        }
    }
}
