package com.xxx.agent.core;

import com.xxx.agent.api.model.PodState;

/**
 * 持久化到本地状态文件的 Pod 状态（方案 9.1）。不可变，每次变化生成新快照。
 */
public record PodStateSnapshot(PodState state,
                               String taskId,
                               Integer stage,
                               String managerPod,
                               String managerAddr,
                               String failType,
                               String failMessage,
                               long stateSince,
                               long prepareDeadlineEpochMs,
                               boolean draining,
                               Long execRecordId,
                               String bootId) {

    public static PodStateSnapshot idle(String bootId) {
        return new PodStateSnapshot(PodState.IDLE, null, null, null, null, null, null, System.currentTimeMillis(), 0, false, null, bootId);
    }

    /** 回到空闲；如果已经收到 drain，进入 DRAINED */
    public PodStateSnapshot toIdleOrDrained() {
        PodState next = draining ? PodState.DRAINED : PodState.IDLE;
        return new PodStateSnapshot(next, null, null, null, null, null, null, System.currentTimeMillis(), 0, draining, null, bootId);
    }

    public PodStateSnapshot toReserved(String taskId, int stage, String managerPod, String managerAddr, long prepareDeadline) {
        return new PodStateSnapshot(PodState.RESERVED, taskId, stage, managerPod, managerAddr, null, null,
                System.currentTimeMillis(), prepareDeadline, draining, null, bootId);
    }

    public PodStateSnapshot toRunning(String taskId, Integer stage, String managerPod, String managerAddr) {
        return new PodStateSnapshot(PodState.RUNNING, taskId, stage, managerPod, managerAddr, null, null,
                System.currentTimeMillis(), 0, draining, null, bootId);
    }

    public PodStateSnapshot toFailed(String failType, String message) {
        return new PodStateSnapshot(PodState.FAILED, taskId, stage, managerPod, managerAddr, failType, message,
                System.currentTimeMillis(), 0, draining, execRecordId, bootId);
    }

    public PodStateSnapshot withDraining() {
        if (state == PodState.IDLE) {
            return new PodStateSnapshot(PodState.DRAINED, null, null, null, null, null, null, System.currentTimeMillis(), 0, true, null, bootId);
        }
        return new PodStateSnapshot(state, taskId, stage, managerPod, managerAddr, failType, failMessage, stateSince,
                prepareDeadlineEpochMs, true, execRecordId, bootId);
    }

    public PodStateSnapshot withStage(Integer newStage) {
        return new PodStateSnapshot(state, taskId, newStage, managerPod, managerAddr, failType, failMessage, stateSince,
                prepareDeadlineEpochMs, draining, execRecordId, bootId);
    }

    public PodStateSnapshot withExecRecordId(Long id) {
        return new PodStateSnapshot(state, taskId, stage, managerPod, managerAddr, failType, failMessage, stateSince,
                prepareDeadlineEpochMs, draining, id, bootId);
    }

    public PodStateSnapshot withBootId(String newBootId) {
        return new PodStateSnapshot(state, taskId, stage, managerPod, managerAddr, failType, failMessage, stateSince,
                prepareDeadlineEpochMs, draining, execRecordId, newBootId);
    }
}
