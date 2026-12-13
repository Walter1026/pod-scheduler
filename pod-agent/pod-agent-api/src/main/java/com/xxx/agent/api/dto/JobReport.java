package com.xxx.agent.api.dto;

import com.xxx.sched.api.dto.FailType;

/** executor -> manager：执行结果 */
public record JobReport(String taskId,
                        int stage,
                        String podName,
                        String bootId,
                        boolean success,
                        FailType failType,
                        String message) {

    public static JobReport success(JobRequest job, String podName, String bootId) {
        return new JobReport(job.taskId(), job.stage(), podName, bootId, true, null, null);
    }

    public static JobReport failed(JobRequest job, String podName, String bootId, FailType failType, String message) {
        return new JobReport(job.taskId(), job.stage(), podName, bootId, false, failType, message);
    }
}
