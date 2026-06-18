package com.darshit.kafka.producer.file;

import com.darshit.kafka.configuration.Base64;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.darshit.kafka.logger.LoggableLogger;
import com.darshit.kafka.model.TransferModel;
import com.darshit.kafka.producer.MessageProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.UUID;

@Service
public class FileTransferService extends LoggableLogger {

    @Value("${application.kafka.max.chunk.size:512}")
    private Integer chunkSize;

    @Autowired
    private Base64 base64Service;

    @Autowired
    private MessageProducer producer;

    @Autowired
    private ObjectMapper objectMapper;

    @Value("${applcation.kafka.file.source.dir}")
    private String fileSourceDir;

    public boolean transfer() throws IOException {
        String filePath = fileSourceDir+"sample-50-MB-pdf-file.pdf";
        String fileId = UUID.randomUUID().toString();
        String fileName = Paths.get(filePath).getFileName().toString();
        byte[] totalFileBytes = Files.readAllBytes(Path.of(filePath));
        int totalChunks = (int) Math.ceil((double) totalFileBytes.length / chunkSize);
        log.info("FileName={} read with size={} in bytes, divided into {} chunks", fileName, totalFileBytes, totalChunks);
        for (int i=0; i<totalChunks; i++) {
            int start = i * chunkSize;
            int end = Math.min(start + chunkSize, totalFileBytes.length);
            byte[] chunk = Arrays.copyOfRange(totalFileBytes, start, end);
            TransferModel model = new TransferModel(fileId, fileName, totalChunks, i, base64Service.encode(chunk));
            producer.sendMessage("darshit-file-transfer", fileId, objectMapper.writeValueAsString(model));
        }

        return true;
    }

}
