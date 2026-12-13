package com.xxx.sched.api.dto;

/**
 * manager 申请执行 Pod。幂等键：taskId + stage。
 *
 * @param managerAddr manager 的基础地址，如 {@code http://10.0.0.8:8080}，scheduler 用它回调 executorAssigned
 */
public record ExecutorApplyRequest(String taskId, int stage, String managerPod, String managerAddr) {
}
