package com.xxx.agent.core;

import com.xxx.agent.api.dto.AssignResult;
import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.agent.api.model.PodMetaKeys;
import com.xxx.agent.api.model.PodState;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.BootInfo;
import com.xxx.sched.api.dto.FailType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/**
 * Pod 状态机（方案 9.1）。所有变化都在本地锁内完成：先写本地状态文件，再同步发布到 Nacos，然后才返回调用方。
 * agent 在本地加锁判断能否接任务，已忙抛 {@link PodBusyStateException}（409），保证一个 Pod 不会同时执行两个任务。
 */
@Component
public class PodStateHolder {
    private static final Logger log = LoggerFactory.getLogger(PodStateHolder.class);

    private final StateFileStore stateFile;
    private final NacosRegistrar registrar;
    private final AgentPodProperties pod;
    private final BootInfo bootInfo;
    private PodStateSnapshot current;
    private volatile boolean registered;
    private volatile boolean dirty;

    public PodStateHolder(StateFileStore stateFile, NacosRegistrar registrar, AgentPodProperties pod, BootInfo bootInfo) {
        this.stateFile = stateFile;
        this.registrar = registrar;
        this.pod = pod;
        this.bootInfo = bootInfo;
        this.current = PodStateSnapshot.idle(bootInfo.bootId());
    }

    public synchronized PodStateSnapshot current() {
        return current;
    }

    // ---------------------------------------------------------------- 启动恢复 / 注册

    /** 启动时恢复状态（不发布 Nacos），由 AgentBootstrap 调用 */
    public synchronized void restore(PodStateSnapshot snapshot) {
        this.current = snapshot.withBootId(bootInfo.bootId());
        stateFile.write(current);
    }

    /** 首次注册到 Nacos：之后的状态变化才会发布 */
    public synchronized void registerNow() {
        registrar.publish(metadata(current));
        registered = true;
        dirty = false;
        log.info("registered to nacos: service={}, state={}", pod.nacosService(), current.state());
    }

    public boolean isRegistered() {
        return registered;
    }

    /** 发布失败后由定时任务补发 */
    public synchronized void republishIfDirty() {
        if (registered && dirty) {
            registrar.publish(metadata(current));
            dirty = false;
            log.info("republished pod state to nacos: {}", current.state());
        }
    }

    public synchronized void markUnregistered() {
        registered = false;
    }

    // ---------------------------------------------------------------- manager

    /**
     * manager 接收任务：非 IDLE 抛 409 -> 数据库 CAS WAITING->RUNNING -> 发布 Nacos busy=true。
     * CAS 失败返回 TASK_NOT_WAITING；Nacos 发布失败时回滚数据库为 WAITING。
     */
    public synchronized AssignResult tryAssign(String taskId, BooleanSupplier claim, Runnable rollback) {
        if (!registered) {
            throw new PodBusyStateException("agent not registered yet");
        }
        if (current.state() != PodState.IDLE) {
            throw new PodBusyStateException("manager is " + current.state() + " (task " + current.taskId() + ")");
        }
        if (!claim.getAsBoolean()) {
            return AssignResult.TASK_NOT_WAITING;
        }
        try {
            transition(current.toRunning(taskId, null, pod.name(), pod.baseAddr()), true);
        } catch (RuntimeException e) {
            rollback.run();
            throw e;
        }
        return AssignResult.ACCEPTED;
    }

    /** manager 当前阶段（仅用于展示） */
    public synchronized void updateStage(String taskId, int stage) {
        if (Objects.equals(current.taskId(), taskId) && current.state() == PodState.RUNNING) {
            transition(current.withStage(stage), false);
        }
    }

    // ---------------------------------------------------------------- executor

    /** IDLE -> RESERVED；同一 taskId 重复调用幂等（刷新截止时间）；其他情况 409 */
    public synchronized void reserve(ReserveRequest req) {
        if (!registered) {
            throw new PodBusyStateException("agent not registered yet");
        }
        if (current.state() == PodState.RESERVED && Objects.equals(current.taskId(), req.taskId())) {
            if (current.prepareDeadlineEpochMs() != req.prepareDeadlineEpochMs()) {
                transition(current.toReserved(req.taskId(), req.stage(), req.managerPod(), req.managerAddr(),
                        req.prepareDeadlineEpochMs()), false);
            }
            return;
        }
        if (current.state() != PodState.IDLE) {
            throw new PodBusyStateException("executor is " + current.state() + " (task " + current.taskId() + ")");
        }
        transition(current.toReserved(req.taskId(), req.stage(), req.managerPod(), req.managerAddr(),
                req.prepareDeadlineEpochMs()), true);
    }

    /** RESERVED -> IDLE（或 DRAINED）；不是本任务的预占时什么都不做 */
    public synchronized boolean unreserve(String taskId) {
        if (current.state() == PodState.RESERVED && Objects.equals(current.taskId(), taskId)) {
            transition(current.toIdleOrDrained(), false);
            return true;
        }
        return false;
    }

    /**
     * RESERVED -> RUNNING。
     *
     * @return true 表示新进入 RUNNING，调用方需要启动执行；false 表示同一任务已在运行（重复下发，幂等）
     */
    public synchronized boolean toRunning(JobRequest job) {
        if (current.state() == PodState.RUNNING && Objects.equals(current.taskId(), job.taskId())
                && Objects.equals(current.stage(), job.stage())) {
            return false;
        }
        if (current.state() != PodState.RESERVED || !Objects.equals(current.taskId(), job.taskId())) {
            throw new PodBusyStateException("executor is " + current.state() + " (task " + current.taskId()
                    + "), cannot run " + job.taskId());
        }
        transition(current.toRunning(job.taskId(), job.stage(), job.managerPod(), job.managerAddr()), true);
        return true;
    }

    public synchronized void bindExecRecord(String taskId, long recordId) {
        if (Objects.equals(current.taskId(), taskId)) {
            PodStateSnapshot next = current.withExecRecordId(recordId);
            stateFile.write(next);
            current = next;
        }
    }

    // ---------------------------------------------------------------- 通用

    /** 任务结束回到 IDLE（已收到 drain 则进入 DRAINED）。FAILED 是终态，不会被改回 */
    public synchronized void toIdle(String taskId) {
        if (!Objects.equals(current.taskId(), taskId)) {
            return;
        }
        if (current.state() == PodState.RUNNING || current.state() == PodState.RESERVED) {
            transition(current.toIdleOrDrained(), false);
        }
    }

    /** 冻结：busy 仍为 true，等待人工删除 Pod */
    public synchronized void toFailed(String taskId, FailType failType, String message) {
        if (current.state() == PodState.FAILED) {
            return;
        }
        if (taskId != null && !Objects.equals(current.taskId(), taskId)) {
            log.warn("toFailed for task {} but current task is {}", taskId, current.taskId());
        }
        transition(current.toFailed(failType.name(), message), false);
        log.error("[ALERT] pod frozen: pod={}, task={}, failType={}, message={}", pod.name(), taskId, failType, message);
    }

    /** 排空：空闲立即 DRAINED；执行中的任务结束后进入 DRAINED（失败则仍为 FAILED） */
    public synchronized PodStateSnapshot drain() {
        if (current.draining() && current.state() != PodState.IDLE) {
            return current;
        }
        transition(current.withDraining(), false);
        log.info("drain requested, state now {}", current.state());
        return current;
    }

    private void transition(PodStateSnapshot next, boolean strict) {
        PodStateSnapshot prev = current;
        stateFile.write(next);
        current = next;
        if (!registered) {
            return;
        }
        try {
            registrar.publish(metadata(next));
            dirty = false;
        } catch (RuntimeException e) {
            if (strict) {
                stateFile.write(prev);
                current = prev;
                throw e;
            }
            dirty = true;
            log.warn("publish state {} to nacos failed, will retry: {}", next.state(), e.getMessage());
        }
    }

    public Map<String, String> metadata(PodStateSnapshot s) {
        Map<String, String> m = new LinkedHashMap<>();
        m.put(PodMetaKeys.POD_NAME, pod.name());
        m.put(PodMetaKeys.POD_IP, pod.ip());
        putIfPresent(m, PodMetaKeys.NODE_NAME, pod.node());
        m.put(PodMetaKeys.ROLE, pod.role().label());
        if (pod.resource() != null) {
            m.put(PodMetaKeys.RESOURCE, pod.resource().label());
        }
        putIfPresent(m, PodMetaKeys.ALGORITHM, pod.algorithm());
        putIfPresent(m, PodMetaKeys.VERSION, pod.version());
        m.put(PodMetaKeys.BOOT_ID, bootInfo.bootId());
        m.put(PodMetaKeys.BUSY, String.valueOf(s.state().busy()));
        m.put(PodMetaKeys.STATE, s.state().name());
        putIfPresent(m, PodMetaKeys.TASK_ID, s.taskId());
        if (s.stage() != null) {
            m.put(PodMetaKeys.STAGE, String.valueOf(s.stage()));
        }
        putIfPresent(m, PodMetaKeys.MANAGER_ADDR, s.managerAddr());
        putIfPresent(m, PodMetaKeys.FAIL_TYPE, s.failType());
        m.put(PodMetaKeys.STATE_SINCE, String.valueOf(s.stateSince()));
        return m;
    }

    private static void putIfPresent(Map<String, String> m, String k, String v) {
        if (v != null && !v.isBlank()) {
            m.put(k, v);
        }
    }
}
