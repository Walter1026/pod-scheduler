package com.xxx.agent.executor;

import com.xxx.sched.api.dto.FailType;

public record JobOutcome(boolean succeeded, FailType failType, String message) {
    public static JobOutcome success() {
        return new JobOutcome(true, null, null);
    }

    public static JobOutcome failed(FailType type, String message) {
        return new JobOutcome(false, type, message);
    }
}
