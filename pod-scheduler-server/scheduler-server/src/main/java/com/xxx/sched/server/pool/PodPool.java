package com.xxx.sched.server.pool;

import com.xxx.agent.api.model.PodState;
import com.xxx.sched.server.config.SchedulerProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * 按资源池分组的 Pod 视图 + 预占表（方案 8.2）。方法都用 synchronized，几百个 Pod 时每次调用都在微秒级。
 */
@Component
public class PodPool {
    private final Map<PoolKey, Map<String, PodView>> pods = new HashMap<>();
    private final Map<String, Reservation> reservations = new HashMap<>();
    private final Map<String, Long> suspects = new HashMap<>();
    private final Map<PoolKey, Long> lastRefreshNanos = new HashMap<>();
    private final Duration reservationTtl;

    public PodPool(SchedulerProperties props) {
        this.reservationTtl = props.reservationTtl();
    }

    /** 用 Nacos 推送或全量拉取的结果整体替换某个资源池 */
    public synchronized void replace(PoolKey pool, Collection<PodView> views) {
        Map<String, PodView> map = new LinkedHashMap<>();
        for (PodView v : views) {
            map.put(v.podName(), v);
        }
        pods.put(pool, map);
        lastRefreshNanos.put(pool, System.nanoTime());
        // Pod 已变为 busy（agent 接手）或已消失：scheduler 侧预占没有存在的必要了
        reservations.values().removeIf(r -> {
            if (!r.pool().equals(pool)) {
                return false;
            }
            PodView v = map.get(r.podName());
            return v == null || !v.idle();
        });
    }

    /** 选空闲最久的 Pod 并预占 */
    public synchronized Optional<PodView> reserve(PoolKey pool, String taskId) {
        long now = System.nanoTime();
        purge(now);
        Optional<PodView> chosen = pods.getOrDefault(pool, Map.of()).values().stream()
                .filter(v -> available(v, now))
                .min(Comparator.comparingLong(PodView::stateSince).thenComparing(PodView::podName));
        chosen.ifPresent(v -> reservations.put(v.podName(),
                new Reservation(pool, v.podName(), taskId, System.currentTimeMillis(), now + reservationTtl.toNanos())));
        return chosen;
    }

    public synchronized void unreserve(String podName) {
        reservations.remove(podName);
    }

    /** 调用失败的 Pod 暂时不再选择 */
    public synchronized void markSuspect(String podName, Duration duration) {
        suspects.put(podName, System.nanoTime() + duration.toNanos());
    }

    public synchronized int idleCount(PoolKey pool) {
        long now = System.nanoTime();
        purge(now);
        return (int) pods.getOrDefault(pool, Map.of()).values().stream().filter(v -> available(v, now)).count();
    }

    public synchronized Optional<PodView> find(PoolKey pool, String podName) {
        if (podName == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(pods.getOrDefault(pool, Map.of()).get(podName));
    }

    public synchronized List<PodView> snapshot(PoolKey pool) {
        return new ArrayList<>(pods.getOrDefault(pool, Map.of()).values());
    }

    public synchronized List<Reservation> reservations() {
        purge(System.nanoTime());
        return new ArrayList<>(reservations.values());
    }

    public synchronized boolean isReserved(String podName) {
        purge(System.nanoTime());
        return reservations.containsKey(podName);
    }

    public synchronized void clearReservations() {
        reservations.clear();
        suspects.clear();
    }

    /** 该资源池视图是否在 maxAge 内刷新过（Nacos 不可用时为 false） */
    public synchronized boolean isFresh(PoolKey pool, Duration maxAge) {
        Long t = lastRefreshNanos.get(pool);
        return t != null && System.nanoTime() - t < maxAge.toNanos();
    }

    /** 各状态数量：IDLE（可分配）/ RESERVED（scheduler 侧预占 + agent 侧预占）/ RUNNING / FAILED / DRAINED */
    public synchronized Map<String, Integer> countByState(PoolKey pool) {
        long now = System.nanoTime();
        purge(now);
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (PodState s : PodState.values()) {
            counts.put(s.name(), 0);
        }
        for (PodView v : pods.getOrDefault(pool, Map.of()).values()) {
            String key = v.state() == PodState.IDLE && reservations.containsKey(v.podName()) ? PodState.RESERVED.name() : v.state().name();
            counts.merge(key, 1, Integer::sum);
        }
        return counts;
    }

    public synchronized int count(PoolKey pool, PodState state) {
        return countByState(pool).getOrDefault(state.name(), 0);
    }

    private boolean available(PodView v, long now) {
        if (!v.idle() || reservations.containsKey(v.podName())) {
            return false;
        }
        Long suspectUntil = suspects.get(v.podName());
        return suspectUntil == null || now - suspectUntil > 0;
    }

    private void purge(long now) {
        reservations.values().removeIf(r -> r.expired(now));
        suspects.values().removeIf(until -> now - until > 0);
    }
}
