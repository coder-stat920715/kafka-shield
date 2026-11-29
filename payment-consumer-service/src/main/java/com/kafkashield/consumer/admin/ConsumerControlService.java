package com.kafkashield.consumer.admin;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

/** Pause and resume are the manual backpressure valve: offsets stay safe, lag grows, processing stops. */
@Service
public class ConsumerControlService {

    private final KafkaListenerEndpointRegistry registry;

    public ConsumerControlService(KafkaListenerEndpointRegistry registry) {
        this.registry = registry;
    }

    public void pauseAll() {
        registry.getListenerContainers().forEach(MessageListenerContainer::pause);
    }

    public void resumeAll() {
        registry.getListenerContainers().forEach(MessageListenerContainer::resume);
    }

    public Map<String, Object> status() {
        Map<String, Object> out = new LinkedHashMap<>();
        for (MessageListenerContainer c : registry.getListenerContainers()) {
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("running", c.isRunning());
            s.put("pauseRequested", c.isPauseRequested());
            s.put("containerPaused", c.isContainerPaused());
            s.put("assignedPartitions", c.getAssignedPartitions());
            out.put(c.getListenerId(), s);
        }
        return out;
    }
}
