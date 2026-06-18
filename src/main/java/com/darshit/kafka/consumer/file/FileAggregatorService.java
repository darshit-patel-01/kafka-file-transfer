package com.darshit.kafka.consumer.file;

import com.darshit.kafka.configuration.Base64;
import com.darshit.kafka.model.TransferModel;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class FileAggregatorService {

    @Autowired
    private ObjectMapper objectMapper;
    @Autowired private RedisTemplate<String, byte[]> redisTemplate;
    @Autowired
    private Base64 base64;

    @Value("${application.kafka.file.output.dir}")
    String outputDir;

    @Value("${application.kafka.file.chunk-ttl}")
    private Duration ttl;

    public void loadData(String kafkaMessage) throws IOException {
        // deserialize message and get in transfermodel
        TransferModel model = objectMapper.readValue(kafkaMessage, TransferModel.class);

        HashOperations<String, String, byte[]> hash = redisTemplate.opsForHash();

        /*
        A Redis Hash is like a Map living inside one Redis key. So this single key holds all chunks of one file:

        file:abc-123:chunks   (one Redis key, type=hash)
            ├── "0" → <bytes of chunk 0>
            ├── "1" → <bytes of chunk 1>
            └── "2" → <bytes of chunk 2>
         */

        String chunkKey = "file:"+model.getFileId()+":chunks";
        hash.put(chunkKey, model.getChunkNumber().toString(), base64.decodeToBytes(model.getBase64EncodedData()));
        redisTemplate.expire(chunkKey, ttl);

        Long totalReceivedChunks = hash.size(chunkKey);

        log.info("Chunk received for fileId={}, chunkNumber={}, totalChunks={}, totalReceivedChunks={}", model.getFileId(), model.getChunkNumber(), model.getTotalChunks(), totalReceivedChunks);

        if (totalReceivedChunks.intValue() == model.getTotalChunks()) {
            // all chunks received, merge all byte streams for this fileId and assamble it
            assembleFile(model);
        }


    }

    private void assembleFile(TransferModel model) throws IOException {
        String opDirWithFileId = outputDir + model.getFileId();
        Files.createDirectories(Path.of(opDirWithFileId));
        Path outputPath = Path.of(opDirWithFileId + File.separator +model.getFileName());

        HashOperations<String , String, byte[]> hash = redisTemplate.opsForHash();
        String chunkKey = "file:"+model.getFileId()+":chunks";

        try (OutputStream os = Files.newOutputStream(outputPath)) {
            for (int i=0; i< model.getTotalChunks() ;i++) {
                os.write(hash.get(chunkKey, "" + i));
            }
        }
        // once written, remove it from redis
        redisTemplate.delete(chunkKey);
        log.info("File successfully written at {} location", outputPath);
    }

}
