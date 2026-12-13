package com.xxx.sched.server.dispatch;

import com.xxx.agent.api.ManagerAgentClient;
import com.xxx.agent.api.dto.ExecutorAssignment;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.feign.Remote;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.leader.LeaderElector;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.pool.PoolResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.concurrent.ExecutorService;

/**
 * 执行 Pod 分配（方案 8.4）。单线程循环按先进先出完成“选 Pod + 预占”（纯内存操作），Feign 通知异步执行。
 */
@Component
public class ExecutorDispatcher {
    private static final Logger log = LoggerFactory.getLogger(ExecutorDispatcher.class);
    /** manager 刚刚还在重发申请：即使 Nacos 视图还没更新到它的 taskId，也认为它仍持有任务 */
    private static final long RECENT_APPLY_MILLIS = 10_000;

    private final ExecutorApplyQueue applyQueue;
    private final PodPool podPool;
    private final PoolResolver poolResolver;
    private final ManagerAgentClient managerClient;
    private final LeaderElector leaderElector;
    private final DispatchSignal signal;
    private final ExecutorService dispatchExecutor;
    private final SchedulerProperties.Dispatch props;
    private volatile boolean running;
    private volatile Thread thread;

    public ExecutorDispatcher(ExecutorApplyQueue applyQueue, PodPool podPool, PoolResolver poolResolver,
                              ManagerAgentClient managerClient, LeaderElector leaderElector, DispatchSignal signal,
                              ExecutorService dispatchExecutor, SchedulerProperties props) {
        this.applyQueue = applyQueue;
        this.podPool = podPool;
        this.poolResolver = poolResolver;
        this.managerClient = managerClient;
        this.leaderElector = leaderElector;
        this.signal = signal;
        this.dispatchExecutor = dispatchExecutor;
        this.props = props.dispatch();
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        thread = new Thread(this::loop, "executor-dispatcher");
        thread.setDaemon(true);
        thread.start();
        log.info("executor dispatcher started");
    }

    public synchronized void stop() {
        running = false;
        if (thread != null) {
            thread.interrupt();
            thread = null;
            log.info("executor dispatcher stopped");
        }
    }

    public boolean isRunning() {
        return running;
    }

    private void loop() {
        while (running && Thread.currentThread() == thread) {          // 旧线程在切主后自动退出
            try {
                if (leaderElector.isLeader()) {                             // 本地安全窗口过期时暂停分配
                    dispatchOnce();
                }
            } catch (Exception e) {
                log.error("dispatch round failed", e);
            }
            signal.awaitQuietly(props.fallbackInterval());
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
        }
    }

    /** 一轮分配；包可见便于测试 */
    void dispatchOnce() {
        long now = System.currentTimeMillis();
        for (PoolKey pool : poolResolver.executorPools()) {
            for (ExecutorApply apply : applyQueue.waiting(pool)) {           // 先进先出，跳过 DISPATCHING 状态的申请
                if (now - apply.lastSeenMillis() > props.applyStaleAfter().toMillis() || !managerStillOwns(apply, now)) {
                    log.info("drop apply {} (manager {} gone or no longer owns task)", apply.key(), apply.managerPod());
                    applyQueue.remove(apply);
                    continue;
                }
                Optional<PodView> pod = podPool.reserve(pool, apply.taskId());
                if (pod.isEmpty()) {
                    break;                                                    // 该资源池没有空闲 Pod，看下一个资源池
                }
                applyQueue.markDispatching(apply);
                PodView p = pod.get();
                dispatchExecutor.execute(() -> notifyManager(apply, p));
            }
        }
    }

    boolean managerStillOwns(ExecutorApply apply, long nowMillis) {
        if (nowMillis - apply.lastSeenMillis() < RECENT_APPLY_MILLIS) {
            return true;
        }
        return podPool.find(PoolKey.MANAGER, apply.managerPod())
                .map(m -> apply.taskId().equals(m.taskId()))
                .orElse(false);
    }

    void notifyManager(ExecutorApply apply, PodView pod) {
        try {
            ExecutorAssignment assignment = new ExecutorAssignment(apply.taskId(), apply.stage(), apply.pool().name(),
                    poolResolver.serviceOf(apply.pool()), pod.podName(), pod.ip(), pod.port(), pod.nodeName(), pod.bootId());
            ApiResult<Void> result = Remote.call(() -> managerClient.executorAssigned(apply.managerUri(), assignment));
            if (result != null && !result.isOk()) {
                // manager 已不再等待这个申请（例如任务已失败）：释放预占
                log.info("manager rejected assignment {} -> {}: {}", apply.key(), pod.podName(), result.code());
                podPool.unreserve(pod.podName());
                signal.wake();
            } else {
                log.info("executor {} assigned to task {} (pool {})", pod.podName(), apply.key(), apply.pool());
            }
            applyQueue.remove(apply);                                         // 预占会在 executor 变为 busy 后自动清除
        } catch (Exception e) {
            log.warn("notify manager {} for {} failed: {}", apply.managerPod(), apply.key(), e.getMessage());
            podPool.unreserve(pod.podName());
            applyQueue.markWaiting(apply);                                    // 回到队列中原来的位置
            signal.wake();
        }
    }
}
