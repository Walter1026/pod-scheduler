package com.xxx.sched.server.controller;

import com.xxx.agent.api.model.PodState;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.dispatch.ExecutorApplyQueue;
import com.xxx.sched.server.leader.LeaderElector;
import com.xxx.sched.server.leader.LeaderMapper;
import com.xxx.sched.server.leader.LeadershipListener;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.pool.PoolResolver;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
public class PoolAdminController {
    private final PodPool podPool;
    private final PoolResolver poolResolver;
    private final ExecutorApplyQueue applyQueue;
    private final LeaderElector elector;
    private final LeadershipListener leadership;
    private final LeaderMapper leaderMapper;
    private final SchedulerProperties props;

    public PoolAdminController(PodPool podPool, PoolResolver poolResolver, ExecutorApplyQueue applyQueue, LeaderElector elector,
                               LeadershipListener leadership, LeaderMapper leaderMapper, SchedulerProperties props) {
        this.podPool = podPool;
        this.poolResolver = poolResolver;
        this.applyQueue = applyQueue;
        this.elector = elector;
        this.leadership = leadership;
        this.leaderMapper = leaderMapper;
        this.props = props;
    }

    /** 各资源池 IDLE / BUSY / FAILED 数量，以及全部 Pod 明细（发布脚本据此找出 DRAINED 的 Pod） */
    @GetMapping("/scheduler/v1/pools")
    public ApiResult<List<PoolSummary>> pools() {
        List<PoolSummary> list = new ArrayList<>();
        for (PoolKey pool : poolResolver.allPools()) {
            List<PodView> pods = podPool.snapshot(pool);
            Map<String, Integer> counts = podPool.countByState(pool);
            List<PodView> frozen = pods.stream().filter(p -> p.state() == PodState.FAILED).toList();
            list.add(new PoolSummary(pool.name(), poolResolver.serviceOf(pool), pods.size(), counts,
                    applyQueue.size(pool), frozen, pods));
        }
        return ApiResult.ok(list);
    }

    @GetMapping("/scheduler/v1/leader")
    public ApiResult<Map<String, Object>> leader() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("self", elector.instanceId());
        m.put("selfIsLeader", elector.isLeader());
        m.put("selfActive", leadership.isActive());
        leaderMapper.current(props.leader().name()).ifPresent(info -> {
            m.put("holder", info.holder());
            m.put("epoch", info.epoch());
            m.put("expireAt", info.expireAt());
            m.put("leaseValid", info.valid());
        });
        return ApiResult.ok(m);
    }

    public record PoolSummary(String pool, String service, int total, Map<String, Integer> counts, int applyWaiting,
                              List<PodView> frozenPods, List<PodView> pods) {
    }
}
