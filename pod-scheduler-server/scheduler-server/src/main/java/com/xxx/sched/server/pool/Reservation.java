package com.xxx.sched.server.pool;

/**
 * scheduler 侧的预占：从选中 Pod 到 Pod 自己变为 busy 之间，防止同一 Pod 被再次选中。
 * Pod 在 Nacos 中变为 busy、Pod 消失或 TTL 到期时自动清除。
 */
public record Reservation(PoolKey pool, String podName, String taskId, long createdAtMillis, long expireAtNanos) {

    public boolean expired(long nowNanos) {
        return nowNanos - expireAtNanos > 0;
    }
}
