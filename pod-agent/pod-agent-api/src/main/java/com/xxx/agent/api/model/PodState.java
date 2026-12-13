package com.xxx.agent.api.model;

/**
 * Pod 状态机（方案 9.1）。busy=false 当且仅当 state=IDLE。
 */
public enum PodState {
    IDLE,
    RESERVED,
    RUNNING,
    /** 冻结，终态，只能删除 Pod 重建 */
    FAILED,
    /** 已排空，不再接任务，可以安全删除 */
    DRAINED;

    public boolean busy() {
        return this != IDLE;
    }
}
