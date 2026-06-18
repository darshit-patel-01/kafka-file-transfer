package com.darshit.kafka.configuration;

import org.springframework.stereotype.Service;

@Service
public class Base64 {

    private final java.util.Base64.Encoder encoder = java.util.Base64.getEncoder();
    private final java.util.Base64.Decoder decoder = java.util.Base64.getDecoder();

    public String encode(String input) {
        return encoder.encodeToString(input.getBytes());
    }

    public String encode(byte[] input) {
        return encoder.encodeToString(input);
    }

    public String decode(String base64) {
        return new String(decoder.decode(base64));
    }
}
