package com.xxx.sched.api.feign;

/** 5xx 或连接失败、超时 */
public class RemoteUnavailableException extends RuntimeException {
    public RemoteUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
