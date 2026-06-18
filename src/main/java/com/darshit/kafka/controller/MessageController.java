package com.darshit.kafka.controller;

import com.darshit.kafka.logger.LoggableLogger;
import com.darshit.kafka.producer.MessageProducer;
import com.darshit.kafka.producer.file.FileTransferService;
import com.darshit.kafka.service.TopicService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
public class MessageController extends LoggableLogger  {

    private final MessageProducer producer;

    private final TopicService topicService;

    @Autowired
    private FileTransferService fileTransferService;

    @PostMapping("/create")
    public String createTopic(
            @RequestParam String name,
            @RequestParam(defaultValue = "1") int partitions,
            @RequestParam(defaultValue = "1") short replicationFactor
    ) {
        return topicService.createTopic(name, partitions, replicationFactor);
    }

    @PostMapping("/send")
    public String sendMessage(@RequestParam String message, @RequestParam String topicName) {
        producer.sendMessage(topicName, "", message);
        return "Message sent: " + message + "to topic:"+topicName;
    }

    @GetMapping("/transfer")
    public void transferFile() throws IOException {
        if (fileTransferService.transfer()) {
            log.info("File successfully sent to consumer");
        } else {
            log.info("Error while sending file to Kafka");
        }

    }

}
