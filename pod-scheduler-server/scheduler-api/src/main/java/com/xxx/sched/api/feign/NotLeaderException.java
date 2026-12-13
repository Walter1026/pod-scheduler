package com.xxx.sched.api.feign;

/** 调到了 scheduler 备节点（HTTP 503 + NOT_LEADER） */
public class NotLeaderException extends RuntimeException {
    public NotLeaderException(String message) {
        super(message);
    }
}
