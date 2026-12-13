package com.xxx.sched.api.dto;

/** 失败类型（方案 5.4） */
public enum FailType {
    ALGO_FAILED,
    ALGO_TIMEOUT,
    ALGO_STALLED,
    ALGO_CRASHED,
    AGENT_RESTARTED,
    STAGE_UPDATE_FAILED,
    EXECUTOR_LOST,
    MANAGER_LOST,
    OSS_LOAD_FAILED,
    TASK_NOT_FOUND,
    AGENT_ERROR
}
