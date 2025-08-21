package com.example.loganalyzer.service.webSocket;

import com.example.loganalyzer.service.common.LLMService;
import com.example.loganalyzer.service.email.EmailService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;
import java.util.Map;

@Service
public class LogProcessorService {

    private final SimpMessagingTemplate messagingTemplate;
    private final LLMService llmService;
    private final EmailService emailService;

    public LogProcessorService(SimpMessagingTemplate messagingTemplate, 
                               LLMService llmService,
                               EmailService emailService) {
        this.messagingTemplate = messagingTemplate;
        this.llmService = llmService;
        this.emailService = emailService;
    }

    @KafkaListener(topics = "log-events", groupId = "log-analyzer")
    public void consume(String message) {
        Map<String, Object> log = parseLog(message);
        if (log == null) return;

        String traceId = extractTraceId(log);
        if (!isFailureLog(log)) return;

        processLog(traceId, log);
    }

    private void processLog(String traceId, Map<String, Object> log) {
        String stackTrace = extractStackTrace(log);
        String summary = llmService.analyze(stackTrace);
        emailService.send(traceId, summary);

        Map<String, Object> payload = Map.of(
            "traceId", traceId,
            "summary", summary,
            "log", log
        );
        messagingTemplate.convertAndSend("/topic/log-updates", payload);
    }

    private Map<String, Object> parseLog(String json) {
        try {
            return new com.fasterxml.jackson.databind.ObjectMapper()
                .readValue(json, Map.class);
        } catch (Exception e) {
            return null;
        }
    }

    private String extractTraceId(Map<String, Object> log) {
        return log.getOrDefault("trace_id", "unknown").toString();
    }

    private boolean isFailureLog(Map<String, Object> log) {
        Map<String, Object> http = (Map<String, Object>) log.get("http");
        if (http != null && http.containsKey("status_code")) {
            int status = (int) http.get("status_code");
            return status >= 400;
        }
        return "ERROR".equalsIgnoreCase((String) log.getOrDefault("level", ""));
    }

    private String extractStackTrace(Map<String, Object> log) {
        return (String) log.getOrDefault("message", "");
    }
}
