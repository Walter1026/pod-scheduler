package com.xxx.sched.api.dto;

public final class ErrorCodes {
    public static final String OK = "OK";
    /** 备节点收到调度类请求（HTTP 503） */
    public static final String NOT_LEADER = "NOT_LEADER";
    /** Pod 已被占用（HTTP 409） */
    public static final String POD_BUSY = "POD_BUSY";
    /** 申请的 stage 与数据库不一致 */
    public static final String STALE = "STALE";
    /** 申请被拒绝：任务不是 RUNNING 或 manager 不一致 */
    public static final String REJECTED = "REJECTED";
    public static final String NOT_FOUND = "NOT_FOUND";
    public static final String INVALID_STATE = "INVALID_STATE";
    public static final String UNAUTHORIZED = "UNAUTHORIZED";
    public static final String BAD_REQUEST = "BAD_REQUEST";
    public static final String INTERNAL_ERROR = "INTERNAL_ERROR";

    private ErrorCodes() {
    }
}
