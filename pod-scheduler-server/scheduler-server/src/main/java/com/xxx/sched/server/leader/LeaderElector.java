package com.xxx.sched.server.leader;

import com.xxx.sched.server.config.SchedulerProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 租约选主：每 renewInterval 抢主/续约一次；本地安全窗口（lease - renewInterval）到期未续约成功就视为已失去主节点身份。
 */
@Component
public class LeaderElector implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(LeaderElector.class);

    private final LeaderMapper leaderMapper;
    private final ApplicationEventPublisher publisher;
    private final SchedulerProperties.Leader props;
    private final String instanceId;
    private final long safeWindowNanos;
    private ScheduledExecutorService ticker;
    private volatile boolean running;
    private volatile boolean leader;
    private volatile long validUntil;
    private volatile long epoch;

    public LeaderElector(LeaderMapper leaderMapper, ApplicationEventPublisher publisher, SchedulerProperties props) {
        this.leaderMapper = leaderMapper;
        this.publisher = publisher;
        this.props = props.leader();
        this.instanceId = props.instanceId();
        this.safeWindowNanos = this.props.safeWindow().toNanos();
    }

    /** 由定时器调用；单独暴露便于测试 */
    public synchronized void tick() {
        Long acquiredEpoch;
        try {
            acquiredEpoch = leaderMapper.tryAcquireOrRenew(props.name(), instanceId, props.lease());
        } catch (Exception e) {
            log.warn("leader lease renew failed, step down: {}", e.getMessage());
            acquiredEpoch = null;                            // 数据库不可达：无法确认身份，立即退位
        }
        if (acquiredEpoch != null) {
            validUntil = System.nanoTime() + safeWindowNanos;
            if (!leader || epoch != acquiredEpoch) {
                boolean wasLeader = leader;
                leader = true;
                epoch = acquiredEpoch;
                if (wasLeader) {
                    publisher.publishEvent(new LeadershipRevoked(instanceId));
                }
                log.info("became leader: instance={}, epoch={}", instanceId, acquiredEpoch);
                publisher.publishEvent(new LeadershipGranted(instanceId, acquiredEpoch));
            }
        } else if (leader) {
            leader = false;
            log.warn("lost leadership: instance={}, epoch={}", instanceId, epoch);
            publisher.publishEvent(new LeadershipRevoked(instanceId));
        }
    }

    /** 所有调度动作执行前都要检查 */
    public boolean isLeader() {
        return leader && System.nanoTime() < validUntil;
    }

    public long epoch() {
        return epoch;
    }

    public String instanceId() {
        return instanceId;
    }

    @Override
    public void start() {
        ticker = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "leader-elector");
            t.setDaemon(true);
            return t;
        });
        running = true;
        ticker.scheduleWithFixedDelay(this::safeTick, 0, props.renewInterval().toMillis(), TimeUnit.MILLISECONDS);
    }

    private void safeTick() {
        try {
            tick();
        } catch (Throwable t) {
            log.error("leader tick error", t);
        }
    }

    @Override
    public void stop() {
        running = false;
        if (ticker != null) {
            ticker.shutdownNow();
        }
        synchronized (this) {
            if (leader) {
                leader = false;
                publisher.publishEvent(new LeadershipRevoked(instanceId));
                try {
                    leaderMapper.release(props.name(), instanceId);
                    log.info("leader lease released: instance={}", instanceId);
                } catch (Exception e) {
                    log.warn("release leader lease failed: {}", e.getMessage());
                }
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** 晚于其他组件启动、早于其他组件停止 */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }
}
