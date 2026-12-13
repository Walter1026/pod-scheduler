package com.xxx.sched.api.feign;

/** 服务端校验 X-Sched-Token 的公共逻辑：未配置 token 时不校验 */
public final class InternalTokenFilterSupport {

    private InternalTokenFilterSupport() {
    }

    public static boolean accepted(String expected, String actual) {
        if (expected == null || expected.isBlank()) {
            return true;
        }
        return expected.equals(actual);
    }
}
