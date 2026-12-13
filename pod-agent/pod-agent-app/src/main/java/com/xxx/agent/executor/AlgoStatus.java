package com.xxx.agent.executor;

/** 算法 GET /status/{taskId} 返回（方案 9.5） */
public record AlgoStatus(String taskId, String state, Double progress, Long processedFrames, String message) {
    public static final String RUNNING = "RUNNING";
    public static final String SUCCEEDED = "SUCCEEDED";
    public static final String FAILED = "FAILED";
}
