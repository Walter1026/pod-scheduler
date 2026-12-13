package com.xxx.agent.executor;

import com.alibaba.nacos.api.naming.pojo.Instance;
import com.xxx.agent.api.model.PodMetaKeys;
import com.xxx.agent.api.model.PodState;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.core.NacosRegistrar;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.agent.core.PodStateSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * RESERVED 不设固定超时（方案 9.1），只在以下情况自动回到 IDLE：
 * manager 已从 Nacos 消失、manager 当前的 taskId 已经不是本任务，或者超过 prepareDeadline + 10 分钟。
 */
@Component
public class ReservationGuard implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(ReservationGuard.class);
    /** 连续几次检查都不满足才释放，避免 Nacos 推送抖动 */
    private static final int STRIKES = 2;

    private final PodStateHolder stateHolder;
    private final NacosRegistrar registrar;
    private final AgentPodProperties pod;
    private final AgentProperties props;
    private final ScheduledExecutorService scheduler;
    private ScheduledFuture<?> future;
    private String strikeTask;
    private int strikes;

    public ReservationGuard(PodStateHolder stateHolder, NacosRegistrar registrar, AgentPodProperties pod, AgentProperties props,
                            @Qualifier("agentScheduler") ScheduledExecutorService scheduler) {
        this.stateHolder = stateHolder;
        this.registrar = registrar;
        this.pod = pod;
        this.props = props;
        this.scheduler = scheduler;
    }

    public synchronized void check() {
        PodStateSnapshot s = stateHolder.current();
        if (s.state() != PodState.RESERVED) {
            strikes = 0;
            strikeTask = null;
            return;
        }
        long now = System.currentTimeMillis();
        long graceMs = props.executor().reservedGraceAfterDeadline().toMillis();
        if (s.prepareDeadlineEpochMs() > 0 && now > s.prepareDeadlineEpochMs() + graceMs) {
            release(s, "prepare deadline exceeded");
            return;
        }
        Optional<Boolean> managerOwns = managerStillOwns(s);
        if (managerOwns.isEmpty()) {
            return;                                                          // Nacos 不可用：不据此判断
        }
        if (managerOwns.get()) {
            strikes = 0;
            return;
        }
        if (!s.taskId().equals(strikeTask)) {
            strikeTask = s.taskId();
            strikes = 0;
        }
        if (++strikes >= STRIKES) {
            release(s, "manager " + s.managerPod() + " gone or no longer holds the task");
        }
    }

    private Optional<Boolean> managerStillOwns(PodStateSnapshot s) {
        try {
            List<Instance> managers = registrar.instances(props.managerService());
            return Optional.of(managers.stream().anyMatch(i ->
                    s.managerPod() != null && s.managerPod().equals(i.getMetadata().get(PodMetaKeys.POD_NAME))
                            && s.taskId().equals(i.getMetadata().get(PodMetaKeys.TASK_ID))));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    private void release(PodStateSnapshot s, String reason) {
        if (stateHolder.unreserve(s.taskId())) {
            log.warn("reservation for task {} released automatically: {}", s.taskId(), reason);
        }
        strikes = 0;
        strikeTask = null;
    }

    @Override
    public void start() {
        if (pod.isExecutor()) {
            long ms = props.executor().reservedCheckInterval().toMillis();
            future = scheduler.scheduleWithFixedDelay(() -> {
                try {
                    check();
                } catch (Throwable t) {
                    log.error("reservation guard error", t);
                }
            }, ms, ms, TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void stop() {
        if (future != null) {
            future.cancel(true);
            future = null;
        }
    }

    @Override
    public boolean isRunning() {
        return future != null;
    }
}
