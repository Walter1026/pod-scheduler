package com.xxx.agent.config;

import org.springframework.stereotype.Component;

import java.util.UUID;

/** 每次启动生成的 UUID，用于识别重启 */
@Component
public class BootInfo {
    private final String bootId = UUID.randomUUID().toString();
    private final long bootTime = System.currentTimeMillis();

    public String bootId() {
        return bootId;
    }

    public long bootTime() {
        return bootTime;
    }
}
