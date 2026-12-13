package com.xxx.agent.core;

/** 本地状态不允许该操作（映射为 HTTP 409） */
public class PodBusyStateException extends RuntimeException {
    public PodBusyStateException(String message) {
        super(message);
    }
}
