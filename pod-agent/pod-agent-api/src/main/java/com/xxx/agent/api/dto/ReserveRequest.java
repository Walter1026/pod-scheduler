package com.xxx.agent.api.dto;

/**
 * manager -> executor：预占。
 *
 * @param prepareDeadlineEpochMs manager 预计完成准备（OSS 下载）的截止时间，超过它 + 10 分钟仍未 dispatch 时 executor 自动回到 IDLE
 */
public record ReserveRequest(String taskId, int stage, String managerPod, String managerAddr, long prepareDeadlineEpochMs) {
}
