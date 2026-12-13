package com.xxx.sched.server.dispatch;

import com.xxx.sched.server.pool.PoolKey;

import java.net.URI;

/** 一条执行 Pod 申请，幂等键 taskId:stage */
public final class ExecutorApply {
    public enum State { WAITING, DISPATCHING }

    private final String taskId;
    private final int stage;
    private final PoolKey pool;
    private final long enqueuedAtMillis;
    private volatile String managerPod;
    private volatile String managerAddr;
    private volatile long lastSeenMillis;
    private volatile State state = State.WAITING;

    public ExecutorApply(String taskId, int stage, PoolKey pool, String managerPod, String managerAddr) {
        this.taskId = taskId;
        this.stage = stage;
        this.pool = pool;
        this.managerPod = managerPod;
        this.managerAddr = managerAddr;
        this.enqueuedAtMillis = System.currentTimeMillis();
        this.lastSeenMillis = enqueuedAtMillis;
    }

    public static String key(String taskId, int stage) {
        return taskId + ":" + stage;
    }

    public String key() {
        return key(taskId, stage);
    }

    void refresh(String managerPod, String managerAddr) {
        this.managerPod = managerPod;
        this.managerAddr = managerAddr;
        this.lastSeenMillis = System.currentTimeMillis();
    }

    void state(State state) {
        this.state = state;
    }

    public URI managerUri() {
        return URI.create(managerAddr);
    }

    public String taskId() {
        return taskId;
    }

    public int stage() {
        return stage;
    }

    public PoolKey pool() {
        return pool;
    }

    public String managerPod() {
        return managerPod;
    }

    public String managerAddr() {
        return managerAddr;
    }

    public long enqueuedAtMillis() {
        return enqueuedAtMillis;
    }

    public long lastSeenMillis() {
        return lastSeenMillis;
    }

    public State state() {
        return state;
    }
}
