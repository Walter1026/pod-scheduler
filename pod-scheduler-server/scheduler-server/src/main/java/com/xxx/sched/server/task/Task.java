package com.xxx.sched.server.task;

import java.time.OffsetDateTime;

public record Task(String taskId,
                   String ossPath,
                   Long inputSizeBytes,
                   int stage,
                   TaskStatus status,
                   String managerPod,
                   String managerIp,
                   String executorPod,
                   String executorIp,
                   String executorNode,
                   Integer failStage,
                   String failType,
                   String failReason,
                   OffsetDateTime failedAt,
                   int resubmitCount,
                   OffsetDateTime startedAt,
                   OffsetDateTime finishedAt,
                   OffsetDateTime createdAt,
                   OffsetDateTime updatedAt) {
}
