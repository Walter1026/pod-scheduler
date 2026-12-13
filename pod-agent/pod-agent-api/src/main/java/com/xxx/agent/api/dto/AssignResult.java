package com.xxx.agent.api.dto;

public enum AssignResult {
    ACCEPTED,
    /** 数据库 CAS 失败：任务已被处理 */
    TASK_NOT_WAITING
}
