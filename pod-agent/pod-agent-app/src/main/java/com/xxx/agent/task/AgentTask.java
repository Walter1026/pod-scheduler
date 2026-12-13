package com.xxx.agent.task;

public record AgentTask(String taskId, String ossPath, Long inputSizeBytes, int stage, String status, String managerPod) {
}
