package com.xxx.agent.manager;

import com.xxx.sched.api.dto.FailType;

/** 任务流程失败：带失败类型和（可能的）执行 Pod */
public class FlowException extends RuntimeException {
    private final FailType failType;
    private final PodRef executor;

    public FlowException(FailType failType, PodRef executor, String message) {
        super(message);
        this.failType = failType;
        this.executor = executor;
    }

    public FlowException(FailType failType, String message, Throwable cause) {
        super(message, cause);
        this.failType = failType;
        this.executor = null;
    }

    public FailType failType() {
        return failType;
    }

    public PodRef executor() {
        return executor;
    }
}
