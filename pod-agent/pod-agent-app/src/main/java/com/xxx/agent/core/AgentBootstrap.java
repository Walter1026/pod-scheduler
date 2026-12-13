package com.xxx.agent.core;

import com.xxx.agent.api.model.PodState;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.config.BootInfo;
import com.xxx.agent.executor.AlgorithmClient;
import com.xxx.agent.task.ExecRecordRepository;
import com.xxx.agent.task.TaskRepository;
import com.xxx.sched.api.dto.FailType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 启动恢复与注册时机（方案 4.3 / 9.2 / 9.4）：
 * <ul>
 *     <li>manager：上次停在 RUNNING -> 将该任务 CAS 为 FAILED(MANAGER_LOST) -> 以 IDLE 状态注册</li>
 *     <li>executor：上次 FAILED -> 保持 FAILED 注册；RESERVED/RUNNING -> FAILED(AGENT_RESTARTED) 并更新执行记录；
 *         先轮询算法 /health，就绪后再注册</li>
 * </ul>
 */
@Component
public class AgentBootstrap implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(AgentBootstrap.class);

    private final StateFileStore stateFile;
    private final PodStateHolder stateHolder;
    private final NacosRegistrar registrar;
    private final TaskRepository taskRepository;
    private final ExecRecordRepository recordRepository;
    private final AlgorithmClient algorithmClient;
    private final AgentPodProperties pod;
    private final AgentProperties props;
    private final BootInfo bootInfo;
    private final ScheduledExecutorService scheduler;
    private volatile boolean running;
    private Thread thread;

    public AgentBootstrap(StateFileStore stateFile, PodStateHolder stateHolder, NacosRegistrar registrar,
                          TaskRepository taskRepository, ExecRecordRepository recordRepository, AlgorithmClient algorithmClient,
                          AgentPodProperties pod, AgentProperties props, BootInfo bootInfo,
                          @Qualifier("agentScheduler") ScheduledExecutorService scheduler) {
        this.stateFile = stateFile;
        this.stateHolder = stateHolder;
        this.registrar = registrar;
        this.taskRepository = taskRepository;
        this.recordRepository = recordRepository;
        this.algorithmClient = algorithmClient;
        this.pod = pod;
        this.props = props;
        this.bootInfo = bootInfo;
        this.scheduler = scheduler;
    }

    @Override
    public void start() {
        running = true;
        log.info("pod agent starting: name={}, ip={}, role={}, resource={}, algorithm={}, service={}, bootId={}",
                pod.name(), pod.ip(), pod.role(), pod.resource(), pod.algorithm(), pod.nacosService(), bootInfo.bootId());
        thread = new Thread(this::bootstrap, "agent-bootstrap");
        thread.setDaemon(true);
        thread.start();
    }

    private void bootstrap() {
        retry("restore state", this::restore);
        if (pod.isExecutor()) {
            log.info("waiting for algorithm health at {}", props.algorithm().baseUrl());
            while (running && !algorithmClient.healthy()) {
                sleep(props.algorithm().healthPollInterval().toMillis());
            }
            log.info("algorithm is healthy");
        }
        retry("register to nacos", stateHolder::registerNow);
        long ms = props.republishInterval().toMillis();
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                stateHolder.republishIfDirty();
            } catch (Exception e) {
                log.warn("republish failed: {}", e.getMessage());
            }
        }, ms, ms, TimeUnit.MILLISECONDS);
    }

    void restore() {
        Optional<PodStateSnapshot> saved = stateFile.read();
        PodStateSnapshot s = saved.orElse(PodStateSnapshot.idle(bootInfo.bootId()));
        PodStateSnapshot next = s;
        if (pod.isManager()) {
            if (s.state() == PodState.RUNNING && s.taskId() != null) {
                int stage = taskRepository.getStage(s.taskId());
                boolean failed = taskRepository.fail(s.taskId(), pod.name(), stage, FailType.MANAGER_LOST, null,
                        "manager agent restarted");
                log.error("[ALERT] manager agent restarted while running task {}: marked MANAGER_LOST={}", s.taskId(), failed);
            }
            next = s.state() == PodState.DRAINED ? s : s.toIdleOrDrained();
        } else {
            if (s.state() == PodState.RESERVED || s.state() == PodState.RUNNING) {
                int n = recordRepository.failRunningForPod(pod.name(), FailType.AGENT_RESTARTED, "executor agent restarted");
                next = s.toFailed(FailType.AGENT_RESTARTED.name(), "executor agent restarted while " + s.state());
                log.error("[ALERT] executor agent restarted while {} task {}: pod frozen as AGENT_RESTARTED ({} exec records updated)",
                        s.state(), s.taskId(), n);
            } else if (s.state() == PodState.IDLE && s.draining()) {
                next = s.withDraining();
            }
        }
        stateHolder.restore(next);
        log.info("state restored: {} (from {})", next.state(), saved.map(x -> x.state().name()).orElse("none"));
    }

    private void retry(String what, Runnable r) {
        while (running) {
            try {
                r.run();
                return;
            } catch (Exception e) {
                log.warn("{} failed, retry in 3s: {}", what, e.getMessage());
                sleep(3000);
            }
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void stop() {
        running = false;
        if (thread != null) {
            thread.interrupt();
        }
        if (stateHolder.isRegistered()) {
            stateHolder.markUnregistered();
            try {
                registrar.deregister();
                log.info("deregistered from nacos");
            } catch (Exception e) {
                log.warn("deregister failed: {}", e.getMessage());
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** 最后启动、最先停止 */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }
}
