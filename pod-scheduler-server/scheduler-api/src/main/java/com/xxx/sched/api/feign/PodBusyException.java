package com.xxx.sched.api.feign;

/** 目标 Pod 已被占用（HTTP 409） */
public class PodBusyException extends RuntimeException {
    public PodBusyException(String message) {
        super(message);
    }
}
