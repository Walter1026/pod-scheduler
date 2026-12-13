package com.xxx.sched.server.pool;

import com.xxx.sched.server.config.SchedulerProperties;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;

/** stage -> 目标资源池；资源池 -> Nacos 服务名 */
@Component
public class PoolResolver {
    private final SchedulerProperties props;

    public PoolResolver(SchedulerProperties props) {
        this.props = props;
    }

    public Optional<PoolKey> poolForStage(int stage) {
        return Optional.ofNullable(props.poolForStage(stage)).filter(p -> props.poolDef(p) != null);
    }

    public String serviceOf(PoolKey pool) {
        SchedulerProperties.PoolDef def = props.poolDef(pool);
        if (def == null) {
            throw new IllegalArgumentException("unknown pool: " + pool);
        }
        return def.service();
    }

    public List<PoolKey> allPools() {
        return props.allPools();
    }

    public List<PoolKey> executorPools() {
        return props.executorPools();
    }

    public int finalStage() {
        return props.finalStage();
    }
}
