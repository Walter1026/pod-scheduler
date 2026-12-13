package com.xxx.sched.api.feign;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import org.slf4j.MDC;

/** 添加内部 Token 和 X-Task-Id（方案 7.4） */
public class SchedRequestInterceptor implements RequestInterceptor {
    private final String token;

    public SchedRequestInterceptor(String token) {
        this.token = token;
    }

    @Override
    public void apply(RequestTemplate template) {
        if (token != null && !token.isBlank()) {
            template.header(SchedHeaders.TOKEN, token);
        }
        String taskId = MDC.get(SchedHeaders.MDC_TASK_ID);
        if (taskId != null) {
            template.header(SchedHeaders.TASK_ID, taskId);
        }
    }
}
