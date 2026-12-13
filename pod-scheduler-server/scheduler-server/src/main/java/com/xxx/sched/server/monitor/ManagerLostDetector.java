package com.xxx.sched.server.monitor;

import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.registry.PoolSnapshotListener;
import com.xxx.sched.server.task.Task;
import com.xxx.sched.server.task.TaskRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * manager 消失检测（方案 8.5，只在主节点执行判定）。
 * <ul>
 *     <li>事件触发：带 taskId 的 manager 从 Nacos 消失或 bootId 变化，宽限期后仍未恢复 -> FAILED(MANAGER_LOST)</li>
 *     <li>定时兜底：RUNNING 且长时间未更新的任务，在 Nacos 中找不到 taskId 一致的 manager -> 同样标记失败</li>
 * </ul>
 */
@Component
public class ManagerLostDetector implements PoolSnapshotListener {
    private static final Logger log = LoggerFactory.getLogger(ManagerLostDetector.class);

    private final PodPool podPool;
    private final TaskRepository taskRepository;
    private final SchedulerProperties props;
    /** podName -> 上次看到的带任务 manager */
    private final Map<String, PodView> knownBusy = new HashMap<>();
    /** podName|taskId -> 待判定 */
    private final Map<String, Pending> pending = new HashMap<>();
    private ScheduledExecutorService executor;
    private ScheduledFuture<?> checkFuture;
    private ScheduledFuture<?> sweepFuture;
    private volatile BooleanSupplier activeCheck = () -> false;

    public ManagerLostDetector(PodPool podPool, TaskRepository taskRepository, SchedulerProperties props) {
        this.podPool = podPool;
        this.taskRepository = taskRepository;
        this.props = props;
    }

    record Pending(String podName, String taskId, String bootId, long deadlineMillis) {
    }

    @Override
    public synchronized void onSnapshot(PoolKey pool, List<PodView> pods) {
        if (!PoolKey.MANAGER.equals(pool)) {
            return;
        }
        Map<String, PodView> current = new HashMap<>();
        for (PodView p : pods) {
            current.put(p.podName(), p);
        }
        long now = System.currentTimeMillis();
        for (PodView prev : knownBusy.values()) {
            PodView cur = current.get(prev.podName());
            boolean gone = cur == null;
            boolean restarted = cur != null && prev.bootId() != null && !prev.bootId().equals(cur.bootId());
            if (gone || restarted) {
                pending.putIfAbsent(prev.podName() + "|" + prev.taskId(),
                        new Pending(prev.podName(), prev.taskId(), prev.bootId(), now + props.managerLostGrace().toMillis()));
                log.warn("manager {} (task {}) {}; wait {} before marking MANAGER_LOST",
                        prev.podName(), prev.taskId(), gone ? "disappeared" : "restarted", props.managerLostGrace());
            }
        }
        knownBusy.clear();
        for (PodView p : pods) {
            if (p.taskId() != null) {
                knownBusy.put(p.podName(), p);
            }
        }
    }

    /** 处理到期的待判定项 */
    public void checkPending() {
        if (!activeCheck.getAsBoolean()) {
            return;
        }
        long now = System.currentTimeMillis();
        List<Pending> due;
        synchronized (this) {
            due = pending.values().stream().filter(p -> now >= p.deadlineMillis()).toList();
            due.forEach(p -> pending.remove(p.podName() + "|" + p.taskId()));
        }
        for (Pending p : due) {
            Optional<PodView> cur = podPool.find(PoolKey.MANAGER, p.podName());
            boolean recovered = cur.isPresent() && p.taskId().equals(cur.get().taskId())
                    && (p.bootId() == null || p.bootId().equals(cur.get().bootId()));
            if (recovered) {
                log.info("manager {} recovered within grace period", p.podName());
                continue;
            }
            markLost(p.taskId(), p.podName(), "manager pod disappeared or agent restarted");
        }
    }

    /** 定时兜底，也能覆盖切主期间漏掉的事件 */
    public void sweep() {
        if (!activeCheck.getAsBoolean()) {
            return;
        }
        if (!podPool.isFresh(PoolKey.MANAGER, props.nacosFullRefresh().multipliedBy(3))) {
            log.warn("manager pool view is stale (nacos unavailable?), skip manager-lost sweep");
            return;
        }
        for (Task t : taskRepository.findRunningNotUpdatedSince(props.managerLostSweepAge())) {
            if (t.managerPod() == null) {
                continue;
            }
            boolean owned = podPool.find(PoolKey.MANAGER, t.managerPod())
                    .map(m -> t.taskId().equals(m.taskId()))
                    .orElse(false);
            if (!owned) {
                markLost(t.taskId(), t.managerPod(), "no manager in nacos holds this task (sweep)");
            }
        }
    }

    private void markLost(String taskId, String managerPod, String reason) {
        int n = taskRepository.failManagerLost(taskId, managerPod, reason);
        if (n > 0) {
            log.error("[ALERT] task {} marked FAILED(MANAGER_LOST): manager={}, reason={}", taskId, managerPod, reason);
        }
    }

    public synchronized void start(BooleanSupplier active) {
        this.activeCheck = active;
        if (executor == null) {
            executor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "manager-lost-detector");
                t.setDaemon(true);
                return t;
            });
        }
        if (checkFuture == null) {
            checkFuture = executor.scheduleWithFixedDelay(() -> safe(this::checkPending), 5, 5, TimeUnit.SECONDS);
            long sweepMs = props.managerLostSweepInterval().toMillis();
            sweepFuture = executor.scheduleWithFixedDelay(() -> safe(this::sweep), sweepMs, sweepMs, TimeUnit.MILLISECONDS);
            log.info("manager lost detector started");
        }
    }

    public synchronized void stop() {
        activeCheck = () -> false;
        if (checkFuture != null) {
            checkFuture.cancel(true);
            sweepFuture.cancel(true);
            checkFuture = null;
            sweepFuture = null;
        }
    }

    public synchronized int pendingCount() {
        return pending.size();
    }

    Duration grace() {
        return props.managerLostGrace();
    }

    private static void safe(Runnable r) {
        try {
            r.run();
        } catch (Throwable t) {
            log.error("manager lost detector error", t);
        }
    }
}
