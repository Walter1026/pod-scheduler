package com.xxx.sched.api.feign;

public final class SchedHeaders {
    public static final String TOKEN = "X-Sched-Token";
    public static final String TASK_ID = "X-Task-Id";
    /** MDC key，同时用于透传 X-Task-Id */
    public static final String MDC_TASK_ID = "taskId";

    private SchedHeaders() {
    }
}
