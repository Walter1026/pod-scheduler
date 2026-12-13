package com.xxx.agent.web;

import com.xxx.sched.api.feign.InternalTokenFilterSupport;
import com.xxx.sched.api.feign.SchedHeaders;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/** /agent/manager/** 与 /agent/executor/** 校验内部 Token；X-Task-Id 放进 MDC */
@Component
public class InternalTokenFilter extends OncePerRequestFilter {
    private final String token;

    public InternalTokenFilter(@Value("${sched.internal-token:}") String token) {
        this.token = token;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String path = request.getRequestURI();
        boolean internal = path.startsWith("/agent/manager/") || path.startsWith("/agent/executor/");
        if (internal && !InternalTokenFilterSupport.accepted(token, request.getHeader(SchedHeaders.TOKEN))) {
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setContentType("application/json");
            response.getWriter().write("{\"code\":\"UNAUTHORIZED\",\"message\":\"invalid internal token\"}");
            return;
        }
        String taskId = request.getHeader(SchedHeaders.TASK_ID);
        if (taskId != null) {
            MDC.put(SchedHeaders.MDC_TASK_ID, taskId);
        }
        try {
            chain.doFilter(request, response);
        } finally {
            MDC.remove(SchedHeaders.MDC_TASK_ID);
        }
    }
}
