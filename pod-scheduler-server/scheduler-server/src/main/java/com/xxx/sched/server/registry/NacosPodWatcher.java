package com.xxx.sched.server.registry;

import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.listener.NamingEvent;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.xxx.sched.server.config.NamingServiceProvider;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.dispatch.DispatchSignal;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.pool.PoolResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 按资源池分别订阅 Nacos 服务（推送），另外每 nacosFullRefresh 全量拉取一次兜底。主备节点都运行（方案 8.2）。
 */
@Component
public class NacosPodWatcher implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(NacosPodWatcher.class);

    private final NamingServiceProvider naming;
    private final PodPool podPool;
    private final PoolResolver poolResolver;
    private final DispatchSignal signal;
    private final List<PoolSnapshotListener> listeners;
    private final SchedulerProperties props;
    private final Set<PoolKey> subscribed = ConcurrentHashMap.newKeySet();
    private ScheduledExecutorService refresher;
    private volatile boolean running;

    public NacosPodWatcher(NamingServiceProvider naming, PodPool podPool, PoolResolver poolResolver, DispatchSignal signal,
                           List<PoolSnapshotListener> listeners, SchedulerProperties props) {
        this.naming = naming;
        this.podPool = podPool;
        this.poolResolver = poolResolver;
        this.signal = signal;
        this.listeners = listeners;
        this.props = props;
    }

    @Override
    public void start() {
        running = true;
        refresher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "nacos-pod-watcher");
            t.setDaemon(true);
            return t;
        });
        refresher.scheduleWithFixedDelay(this::refreshAll, 0, props.nacosFullRefresh().toMillis(), TimeUnit.MILLISECONDS);
    }

    /** 订阅（未订阅成功的资源池重试）+ 全量拉取 */
    public void refreshAll() {
        for (PoolKey pool : poolResolver.allPools()) {
            String service = poolResolver.serviceOf(pool);
            try {
                NamingService ns = naming.get();
                if (!subscribed.contains(pool)) {
                    ns.subscribe(service, props.podGroup(), listenerFor(pool));
                    subscribed.add(pool);
                    log.info("subscribed nacos service {}@{} for pool {}", service, props.podGroup(), pool);
                }
                List<Instance> instances = ns.getAllInstances(service, props.podGroup(), false);
                apply(pool, instances);
            } catch (Throwable e) {
                log.warn("refresh pool {} from nacos failed: {}", pool, e.getMessage());
            }
        }
    }

    private EventListener listenerFor(PoolKey pool) {
        return event -> {
            if (event instanceof NamingEvent ne) {
                try {
                    apply(pool, ne.getInstances());
                } catch (Throwable e) {
                    log.warn("apply nacos push for pool {} failed", pool, e);
                }
            }
        };
    }

    void apply(PoolKey pool, List<Instance> instances) {
        List<PodView> views = instances.stream()
                .filter(Instance::isHealthy)
                .filter(Instance::isEnabled)
                .map(i -> PodView.fromInstance(pool, i))
                .toList();
        podPool.replace(pool, views);
        for (PoolSnapshotListener l : listeners) {
            try {
                l.onSnapshot(pool, views);
            } catch (Exception e) {
                log.warn("pool snapshot listener failed", e);
            }
        }
        signal.wake();                                     // 推送到达时立即唤醒分配循环
    }

    @Override
    public void stop() {
        running = false;
        if (refresher != null) {
            refresher.shutdownNow();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 0;
    }
}
