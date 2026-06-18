package com.darshit.kafka.consumer;

import com.darshit.kafka.consumer.file.FileAggregatorService;
import com.darshit.kafka.logger.LoggableLogger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Service
public class MessageConsumer extends LoggableLogger {

    @Autowired
    private FileAggregatorService aggregatorService;

    @KafkaListener(topics = "darshit-test-topic", groupId = "demo-group")
    public void listen(String message) {
        log.info("Received message: " + message);
    }

    @KafkaListener(topics = "darshit-file-transfer", groupId = "demo-file-transfer")
    public void readFile(String message) throws IOException {
        aggregatorService.loadData(message);
    }

}
