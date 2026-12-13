package com.xxx.sched.api.dto;

/** 任务最终结果（manager -> scheduler），用于统计和告警 */
public record TaskReport(String taskId,
                         boolean success,
                         int stage,
                         FailType failType,
                         String executorPod,
                         String executorIp,
                         String executorNode,
                         String message,
                         String managerPod) {

    public static TaskReport completed(String taskId, int finalStage, String managerPod) {
        return new TaskReport(taskId, true, finalStage, null, null, null, null, null, managerPod);
    }

    public static TaskReport failed(String taskId, int stage, FailType failType, String executorPod,
                                    String executorIp, String executorNode, String message, String managerPod) {
        return new TaskReport(taskId, false, stage, failType, executorPod, executorIp, executorNode, message, managerPod);
    }
}
