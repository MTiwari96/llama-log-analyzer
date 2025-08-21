
package com.example.loganalyzer.service.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.HashMap;
import java.util.Map;

@Service
public class LLMService {
    public String analyze(String logContent) {
        return callLlmApi(logContent);
    }

    public String callLlmApi(String request) {
        RestTemplate restTemplate = new RestTemplate();
        Map<String, String> body = new HashMap<>();
        body.put("prompt", "Analyze the following Java stack trace and suggest a fix: " + request);
        body.put("model", "codellama:13b");

        String response = restTemplate.postForObject(
                "http://localhost:11434/api/generate", body, String.class);

        StringBuilder combined = new StringBuilder();
        ObjectMapper mapper = new ObjectMapper();
        for (String line : response.split("\n")) {
            if (line.trim().isEmpty() ||
                    line.equalsIgnoreCase("\n")) continue;
            Map<String, Object> json = null;
            try {
                json = mapper.readValue(line, Map.class);
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
            Object resp = json.get("response");

            if (resp != null) {
                String responseText = resp.toString().replace("\\n", System.lineSeparator());
                combined.append(responseText);
            }

        }

        String resultText = combined.toString().replace("\n", System.lineSeparator());

        return resultText;

    }
}
