package com.xxx.agent.api.dto;

import com.xxx.agent.api.model.PodState;
import com.xxx.sched.api.dto.FailType;

/**
 * executor 上某个任务的执行情况。
 *
 * @param result RUNNING / SUCCESS / FAILED
 */
public record JobStatusView(String taskId,
                            int stage,
                            String result,
                            PodState podState,
                            String bootId,
                            FailType failType,
                            String message,
                            Double progress) {
    public static final String RUNNING = "RUNNING";
    public static final String SUCCESS = "SUCCESS";
    public static final String FAILED = "FAILED";
}
