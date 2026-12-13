package com.xxx.agent.api.dto;

/** manager -> executor：下发任务 */
public record JobRequest(String taskId,
                         int stage,
                         String managerPod,
                         String managerAddr,
                         String inputDir,
                         String outputDir,
                         long inputSizeBytes) {
}
