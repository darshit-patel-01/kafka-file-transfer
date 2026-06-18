package com.darshit.kafka.consumer.file;

import com.darshit.kafka.configuration.Base64;
import com.darshit.kafka.model.TransferModel;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class FileAggregatorService {

    private final Map<String, TreeMap<Integer, byte[]>> chunkBuffer = new ConcurrentHashMap<>();
    private final Map<String, Integer> totalChunksMap = new ConcurrentHashMap<>();

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private Base64 base64;

    @Value("${application.kafka.file.output.dir}")
    String outputDir;

    public void loadData(String kafkaMessage) throws IOException {
        // deserialize message and get in transfermodel
        TransferModel model = objectMapper.readValue(kafkaMessage, TransferModel.class);
        // check if fileId exist in existing map that holds temporary data
        // if exist, add it in existing map's tree map else create new tree map and add it
        chunkBuffer.computeIfAbsent(model.getFileId(), c -> new TreeMap<>())
                .put(model.getChunkNumber(), base64.decode(model.getBase64EncodedData()).getBytes());
        // add fileId and how many chunks it has in this map
        totalChunksMap.put(model.getFileId(), model.getTotalChunks());

        log.info("Chunk received for fileId={}, chunkNumber={}, totalChunks={}, bufferSize={}", model.getFileId(), model.getChunkNumber(), model.getTotalChunks(), chunkBuffer.get(model.getFileId()).size());

        if (chunkBuffer.get(model.getFileId()).size() == model.getTotalChunks()) {
            // all chunks received, merge all byte streams for this fileId and assamble it
            assembleFile(model);
        }


    }

    private void assembleFile(TransferModel model) throws IOException {
        String opDirWithFileId = outputDir + model.getFileId();
        Files.createDirectories(Path.of(opDirWithFileId));
        Path outputPath = Path.of(opDirWithFileId + File.separator +model.getFileName());

        try (OutputStream os = Files.newOutputStream(outputPath)) {
            for (byte[] smallChunk : chunkBuffer.get(model.getFileId()).values()) {
                os.write(smallChunk);
            }
        }
        // once written, remove it from map
        chunkBuffer.remove(model.getFileId());
        totalChunksMap.remove(model.getFileId());
        log.info("File successfully written at {} location", outputPath);
    }

}
