
package com.example.loganalyzer.service.scheduler;

import com.example.loganalyzer.service.common.OpenSearchLogFetcher;
import com.example.loganalyzer.service.common.LLMService;
import com.example.loganalyzer.service.email.EmailService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Optional;

@Component
public class LogStreamProcessor {

    @Autowired
    private OpenSearchLogFetcher logFetcher;

    @Autowired
    private LLMService llmService;

    @Autowired
    private EmailService emailService;

  // @Scheduled(fixedRate = 10000)
    public void streamLogs() {
        List<Map<String, Object>> logs = logFetcher.fetchNewLogs("*");

        for (Map<String, Object> log : logs) {

            String traceId = extractTraceId(log);
            String stackTrace = extractStackTrace(log);
            String summary = llmService.analyze(stackTrace);
            emailService.send(traceId, summary);
        }
    }

    private String extractTraceId(Map<String, Object> log) {
        return Optional.ofNullable(log.get("trace_id"))
                .orElse(log.get("correlationId"))
                .toString();
    }

    private String extractStackTrace(Map<String, Object> log) {
        return Optional.ofNullable(log.get("stackTrace"))
                .orElse(log.get("message"))
                .toString();
    }
}
