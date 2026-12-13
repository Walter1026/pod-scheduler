package com.xxx.agent.api.model;

import java.util.Locale;

public enum ResourceType {
    CPU,
    CPU_GPU;

    /** {@code cpu-gpu} -> {@code CPU_GPU}；空串返回 null */
    public static ResourceType fromLabel(String label) {
        if (label == null || label.isBlank()) {
            return null;
        }
        return valueOf(label.trim().replace('-', '_').toUpperCase(Locale.ROOT));
    }

    public String label() {
        return name().toLowerCase(Locale.ROOT).replace('_', '-');
    }
}
