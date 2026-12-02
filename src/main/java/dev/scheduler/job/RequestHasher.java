package dev.scheduler.job;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns a submission into canonical JSON and a SHA-256 hash.
 *
 * <p>Canonical means object keys are sorted at every level, so {@code {"a":1,"b":2}} and
 * {@code {"b":2,"a":1}} count as the same request (FR2). Times are compared as instants, so
 * {@code 10:00Z} and {@code 11:00+01:00} are equal too.
 */
@Component
public class RequestHasher {

    private final JsonMapper jsonMapper;

    public RequestHasher(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    /** The payload as canonical JSON text. This is what gets stored and size-checked. */
    public String canonicalPayload(Map<String, Object> payload) {
        return jsonMapper.writeValueAsString(canonicalize(payload));
    }

    /** Hash of everything that defines the request. The idempotency key itself is not part of it. */
    public String hash(NewJob job) {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("type", job.type().wireName());
        request.put("payload", job.payload());
        request.put("runAt", job.runAt() == null ? null : job.runAt().toInstant().toString());
        request.put("maxAttempts", job.maxAttempts());
        byte[] json = jsonMapper.writeValueAsString(canonicalize(request)).getBytes(StandardCharsets.UTF_8);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(json));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is always available", e);
        }
    }

    private static Object canonicalize(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> sorted = new TreeMap<>();
            map.forEach((k, v) -> sorted.put(String.valueOf(k), canonicalize(v)));
            return sorted;
        }
        if (value instanceof List<?> list) {
            List<Object> out = new ArrayList<>(list.size());
            list.forEach(v -> out.add(canonicalize(v)));
            return out;
        }
        return value;
    }
}
