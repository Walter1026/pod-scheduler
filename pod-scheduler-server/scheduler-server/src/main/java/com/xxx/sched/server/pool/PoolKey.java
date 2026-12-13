package com.xxx.sched.server.pool;

/** 资源池标识：MANAGER / ALGO_A / ALGO_B ...（来自 scheduler.pools 配置） */
public record PoolKey(String name) {
    public static final PoolKey MANAGER = new PoolKey("MANAGER");

    @Override
    public String toString() {
        return name;
    }
}
