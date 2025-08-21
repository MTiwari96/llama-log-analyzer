package com.example.loganalyzer.service.common;


import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Instant;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@Component
public class OpenSearchLogFetcher {

    private final RestHighLevelClient client;

    public OpenSearchLogFetcher(RestHighLevelClient client) {
        this.client = client;
    }

    public List<Map<String, Object>> fetchNewLogs(String indexPattern) {
        SearchRequest request = new SearchRequest(indexPattern);
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder()
                .query(QueryBuilders.rangeQuery("@timestamp").gte("now-1m"))
                .size(100)
                .sort("@timestamp", SortOrder.ASC);
        request.source(sourceBuilder);


        try {
            SearchResponse response = client.search(request, RequestOptions.DEFAULT);
            return Arrays.stream(response.getHits().getHits())
                    .map(SearchHit::getSourceAsMap)
                    .collect(Collectors.toList());
        } catch (IOException e) {
            throw new RuntimeException("Failed to fetch logs", e);
        }
    }

    private String getTraceId(Map<String, Object> log, String message) {
        if (log.containsKey("traceId")) {
            return (String) log.get("traceId");
        }
        Pattern p = Pattern.compile("traceId=([a-zA-Z0-9-]+)");
        Matcher m = p.matcher(message);
        return m.find() ? m.group(1) : "NO_TRACE";
    }

    private Instant getTimestamp(Map<String, Object> log, String message) {
        if (log.containsKey("@timestamp")) {
            return Instant.parse((String) log.get("@timestamp"));
        }
        Pattern tsPattern = Pattern.compile("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}");
        Matcher m = tsPattern.matcher(message);
        return m.find() ? Instant.parse(m.group() + "Z") : Instant.now();
    }

    private boolean isNewer(Instant a, Instant b) {
        return a.isAfter(b);
    }
}
