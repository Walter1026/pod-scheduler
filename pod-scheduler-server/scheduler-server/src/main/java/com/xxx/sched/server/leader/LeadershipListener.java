package com.xxx.sched.server.leader;

import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.dispatch.DispatchSignal;
import com.xxx.sched.server.dispatch.ExecutorApplyQueue;
import com.xxx.sched.server.dispatch.ExecutorDispatcher;
import com.xxx.sched.server.dispatch.TaskConsumeLoop;
import com.xxx.sched.server.monitor.ManagerLostDetector;
import com.xxx.sched.server.pool.PodPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 角色切换（方案 2.3）：
 * <ul>
 *     <li>成为主节点：预热（让旧主节点遗留的预占在 agent 侧生效）-> 注册 Nacos -> 启动 MQ 消费循环和执行 Pod 分配循环</li>
 *     <li>失去主节点：立即从 Nacos 注销 -> 停止所有循环 -> 清空申请队列和预占表</li>
 * </ul>
 */
@Component
public class LeadershipListener {
    private static final Logger log = LoggerFactory.getLogger(LeadershipListener.class);

    private final LeaderElector elector;
    private final SchedulerRegistration registration;
    private final TaskConsumeLoop consumeLoop;
    private final ExecutorDispatcher dispatcher;
    private final ManagerLostDetector managerLostDetector;
    private final ExecutorApplyQueue applyQueue;
    private final PodPool podPool;
    private final DispatchSignal signal;
    private final SchedulerProperties props;
    private final ScheduledExecutorService warmupExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "leadership-warmup");
        t.setDaemon(true);
        return t;
    });
    private long generation;
    private volatile boolean active;

    public LeadershipListener(LeaderElector elector, SchedulerRegistration registration, TaskConsumeLoop consumeLoop,
                              ExecutorDispatcher dispatcher, ManagerLostDetector managerLostDetector,
                              ExecutorApplyQueue applyQueue, PodPool podPool, DispatchSignal signal, SchedulerProperties props) {
        this.elector = elector;
        this.registration = registration;
        this.consumeLoop = consumeLoop;
        this.dispatcher = dispatcher;
        this.managerLostDetector = managerLostDetector;
        this.applyQueue = applyQueue;
        this.podPool = podPool;
        this.signal = signal;
        this.props = props;
    }

    @EventListener
    public synchronized void onGranted(LeadershipGranted event) {
        long gen = ++generation;
        log.info("leadership granted (epoch {}), warm up {} before scheduling", event.epoch(), props.leader().warmup());
        warmupExecutor.schedule(() -> activate(gen, event.epoch()), props.leader().warmup().toMillis(), TimeUnit.MILLISECONDS);
    }

    private synchronized void activate(long gen, long epoch) {
        if (gen != generation || !elector.isLeader()) {
            return;
        }
        try {
            registration.register(epoch);
        } catch (Exception e) {
            log.warn("register leader to nacos failed, retry in 3s: {}", e.getMessage());
            warmupExecutor.schedule(() -> activate(gen, epoch), 3, TimeUnit.SECONDS);
            return;
        }
        consumeLoop.start();
        dispatcher.start();
        managerLostDetector.start(this::isActive);
        active = true;
        signal.wake();
        log.info("scheduler is now ACTIVE leader: instance={}, epoch={}", elector.instanceId(), epoch);
    }

    @EventListener
    public synchronized void onRevoked(LeadershipRevoked event) {
        generation++;
        active = false;
        registration.deregister();
        consumeLoop.stop();
        dispatcher.stop();
        managerLostDetector.stop();
        applyQueue.clear();
        podPool.clearReservations();
        log.warn("scheduler stepped down: instance={}", event.instanceId());
    }

    /** 主节点且已完成预热：可以处理调度类请求 */
    public boolean isActive() {
        return active && elector.isLeader();
    }
}
