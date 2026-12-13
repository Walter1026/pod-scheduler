package com.xxx.agent.api.model;

import java.util.Locale;

public enum PodRole {
    MANAGER,
    EXECUTOR;

    /** 小写标签值 -> 枚举；空串返回 null */
    public static PodRole fromLabel(String label) {
        if (label == null || label.isBlank()) {
            return null;
        }
        return valueOf(label.trim().replace('-', '_').toUpperCase(Locale.ROOT));
    }

    public String label() {
        return name().toLowerCase(Locale.ROOT).replace('_', '-');
    }
}
