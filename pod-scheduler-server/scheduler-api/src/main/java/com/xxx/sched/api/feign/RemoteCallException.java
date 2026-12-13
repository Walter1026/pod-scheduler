package com.xxx.sched.api.feign;

/** 远程调用返回了非 2xx（409 / 503 NOT_LEADER / 5xx 之外的其他情况） */
public class RemoteCallException extends RuntimeException {
    private final int status;
    private final String code;

    public RemoteCallException(int status, String code, String message) {
        super("remote call failed: status=" + status + ", code=" + code + ", message=" + message);
        this.status = status;
        this.code = code;
    }

    public int status() {
        return status;
    }

    public String code() {
        return code;
    }
}
