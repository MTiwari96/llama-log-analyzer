package com.example.loganalyzer.service.listener;

import com.example.loganalyzer.service.common.LLMService;
import com.example.loganalyzer.service.email.EmailService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Service
@RequiredArgsConstructor
public class KafkaLogConsumer {

    private final LLMService llmService;
    private final EmailService emailService;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final Map<String, Map<String, Object>> latestLogs = new ConcurrentHashMap<>();

    @KafkaListener(topics = "log-events", groupId = "log-analyzer", containerFactory = "kafkaListenerContainerFactory")
    public void consume(String message) {

        Map<String, Object> log = parseLog(message);
        if (log == null) return;
        String traceId = extractTraceId(log);
        if (!isFailureLog(log)) return;

        latestLogs.compute(traceId, (key, existing) -> {
            if (existing == null || isNewer(log, existing)) {
                processLog(traceId, log);
                return log;
            }
            return existing;
        });
    }

    private void processLog(String traceId, Map<String, Object> log) {
        String stackTrace = extractStackTrace(log);
        String summary = llmService.analyze(stackTrace);
        emailService.send(traceId, summary);
    }

    private Map<String, Object>  parseLog(String message) {
        try {
            return objectMapper.readValue(message, Map.class);
        } catch (Exception e) {
            Map<String, Object> map = new HashMap<>();
            map.put("message", message);
            return map;
        }
    }

    private String extractTraceId(Map<String, Object> log) {
        if (log.containsKey("traceId")) {
            return String.valueOf(log.get("traceId"));
        }
        String message = String.valueOf(log.getOrDefault("message", ""));
        Pattern p = Pattern.compile("traceId=([a-zA-Z0-9-]+)");
        Matcher m = p.matcher(message);
        return m.find() ? m.group(1) : "NO_TRACE";
    }

    /** ✅ Determine if log represents a failure (HTTP non-2xx or gRPC != OK) */
    private boolean isFailureLog(Map<String, Object> log) {
        Object status = log.get("httpStatus");
        if (status instanceof Number) {
            int code = ((Number) status).intValue();
            return code < 200 || code >= 300;
        }
        Object grpc = log.get("grpcCode");
        if (grpc != null) {
            return !"OK".equalsIgnoreCase(grpc.toString());
        }
        // fallback: check message text for "ERROR" or exception keywords
        String msg = String.valueOf(log.getOrDefault("message", ""));
        return msg.contains("Exception") || msg.contains("ERROR") || msg.contains("FAIL");
    }

    private String extractStackTrace(Map<String, Object> log) {
        if (log.containsKey("stackTrace")) {
            return String.valueOf(log.get("stackTrace"));
        }
        return String.valueOf(log.getOrDefault("message", ""));
    }

    private boolean isNewer(Map<String, Object> current, Map<String, Object> existing) {
        Instant currentTs = getTimestamp(current);
        Instant existingTs = getTimestamp(existing);
        return currentTs.isAfter(existingTs);
    }

    private Instant getTimestamp(Map<String, Object> log) {
        Object ts = log.get("@timestamp");
        if (ts != null) {
            try {
                return Instant.parse(ts.toString());
            } catch (Exception ignored) {}
        }
        // fallback: use now if no timestamp
        return Instant.now();
    }


}

