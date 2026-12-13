package com.xxx.sched.server.task;

import java.time.OffsetDateTime;

public record ExecRecord(long id,
                         String taskId,
                         int stage,
                         String podName,
                         String podIp,
                         String nodeName,
                         String bootId,
                         String managerPod,
                         Long inputSizeBytes,
                         Integer timeoutSec,
                         OffsetDateTime startTime,
                         OffsetDateTime endTime,
                         String result,
                         String failType,
                         String failReason,
                         String logPath) {
}
