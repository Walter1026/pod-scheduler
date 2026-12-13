package com.xxx.algomock;

import java.util.Map;

public record RunRequest(String taskId, int stage, String inputDir, String outputDir, long inputSizeBytes,
                         Map<String, Object> params) {
}
