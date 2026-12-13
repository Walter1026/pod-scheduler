package com.xxx.sched.server;

import com.xxx.agent.api.model.PodState;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

public final class SchedulerTestFixtures {

    public static final PoolKey ALGO_A = new PoolKey("ALGO_A");
    public static final PoolKey ALGO_B = new PoolKey("ALGO_B");

    private SchedulerTestFixtures() {
    }

    public static SchedulerProperties defaultProps() {
        return props(Duration.ofSeconds(60), Duration.ofSeconds(90), Duration.ofSeconds(30), Duration.ofSeconds(10));
    }

    public static SchedulerProperties props(Duration reservationTtl,
                                            Duration applyStaleAfter,
                                            Duration managerLostGrace,
                                            Duration nacosFullRefresh) {
        Map<String, SchedulerProperties.PoolDef> pools = new LinkedHashMap<>();
        pools.put("MANAGER", new SchedulerProperties.PoolDef("task-manager-agent", "manager", null, null));
        pools.put("ALGO_A", new SchedulerProperties.PoolDef("task-executor-algo-a", "executor", "cpu", "algo-a"));
        pools.put("ALGO_B", new SchedulerProperties.PoolDef("task-executor-algo-b", "executor", "cpu-gpu", "algo-b"));
        Map<Integer, String> routing = new LinkedHashMap<>();
        routing.put(1, "ALGO_A");
        routing.put(2, "ALGO_B");
        return new SchedulerProperties(
                "sched-1",
                pools,
                routing,
                3,
                reservationTtl,
                nacosFullRefresh,
                "POD_POOL",
                new SchedulerProperties.Dispatch(
                        Duration.ofMillis(20),
                        4,
                        16,
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(30),
                        applyStaleAfter
                ),
                new SchedulerProperties.Leader(
                        "scheduler",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(10),
                        "scheduler-server"
                ),
                managerLostGrace,
                Duration.ofSeconds(60),
                Duration.ofMinutes(2),
                new SchedulerProperties.RocketMq("localhost:8081", "TASK_SCHEDULE", "GID_SCHEDULER_SERVER", Duration.ofSeconds(5)),
                new SchedulerProperties.TaskSource("biz_video_task", "task_id", "oss_path"),
                false
        );
    }

    public static PodView idlePod(PoolKey pool, String podName, long stateSince) {
        return new PodView(pool, podName, "10.0.0.1", 8080, "node-1",
                pool.equals(PoolKey.MANAGER) ? "manager" : "executor",
                "boot-" + podName, false, PodState.IDLE, null, null, null, null, stateSince, "v1");
    }

    public static PodView busyPod(PoolKey pool, String podName, PodState state, String taskId, String bootId, long stateSince) {
        return new PodView(pool, podName, "10.0.0.2", 8080, "node-1",
                pool.equals(PoolKey.MANAGER) ? "manager" : "executor",
                bootId, state.busy(), state, taskId, 1, "http://10.0.0.1:8080",
                state == PodState.FAILED ? "ALGO_FAILED" : null, stateSince, "v1");
    }
}
