package com.xxx.sched.server.metrics;

import com.xxx.agent.api.model.PodState;
import com.xxx.sched.server.dispatch.ExecutorApplyQueue;
import com.xxx.sched.server.leader.LeaderElector;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.pool.PoolResolver;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Component;

/** 方案 13：sched_leader / sched_pool_pods / sched_apply_waiting（sched_task_total 在 TaskReportController） */
@Component
public class SchedulerMetrics {
    private final MeterRegistry registry;
    private final LeaderElector elector;
    private final PodPool podPool;
    private final PoolResolver poolResolver;
    private final ExecutorApplyQueue applyQueue;

    public SchedulerMetrics(MeterRegistry registry, LeaderElector elector, PodPool podPool, PoolResolver poolResolver,
                            ExecutorApplyQueue applyQueue) {
        this.registry = registry;
        this.elector = elector;
        this.podPool = podPool;
        this.poolResolver = poolResolver;
        this.applyQueue = applyQueue;
    }

    @PostConstruct
    public void register() {
        Gauge.builder("sched_leader", () -> elector.isLeader() ? 1 : 0)
                .tag("instance", elector.instanceId())
                .register(registry);
        for (PoolKey pool : poolResolver.allPools()) {
            for (PodState state : PodState.values()) {
                Gauge.builder("sched_pool_pods", () -> podPool.count(pool, state))
                        .tag("pool", pool.name())
                        .tag("state", state.name())
                        .register(registry);
            }
            Gauge.builder("sched_apply_waiting", () -> applyQueue.size(pool))
                    .tag("pool", pool.name())
                    .register(registry);
        }
    }
}
