package com.xxx.sched.api.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;

/**
 * 统一返回体。code = {@link ErrorCodes#OK} 表示成功；其余见 {@link ErrorCodes}。
 */
public record ApiResult<T>(String code, String message, T data) {

    public static <T> ApiResult<T> ok(T data) {
        return new ApiResult<>(ErrorCodes.OK, "ok", data);
    }

    public static ApiResult<Void> ok() {
        return new ApiResult<>(ErrorCodes.OK, "ok", null);
    }

    public static <T> ApiResult<T> error(String code, String message) {
        return new ApiResult<>(code, message, null);
    }

    @JsonIgnore
    public boolean isOk() {
        return ErrorCodes.OK.equals(code);
    }
}
