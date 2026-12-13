package com.xxx.sched.server.dispatch;

import com.xxx.sched.server.pool.PoolKey;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 每个资源池一个先进先出队列（主节点内存，切主后由 manager 重发重建）。重复申请只刷新时间，不改变排队位置。
 */
@Component
public class ExecutorApplyQueue {
    private final Map<PoolKey, LinkedHashMap<String, ExecutorApply>> queues = new HashMap<>();

    public synchronized ExecutorApply offer(PoolKey pool, String taskId, int stage, String managerPod, String managerAddr) {
        LinkedHashMap<String, ExecutorApply> q = queues.computeIfAbsent(pool, k -> new LinkedHashMap<>());
        String key = ExecutorApply.key(taskId, stage);
        ExecutorApply existing = q.get(key);
        if (existing != null) {
            existing.refresh(managerPod, managerAddr);
            return existing;
        }
        ExecutorApply apply = new ExecutorApply(taskId, stage, pool, managerPod, managerAddr);
        q.put(key, apply);
        return apply;
    }

    /** 先进先出，跳过 DISPATCHING 状态的申请 */
    public synchronized List<ExecutorApply> waiting(PoolKey pool) {
        List<ExecutorApply> list = new ArrayList<>();
        for (ExecutorApply a : queues.getOrDefault(pool, new LinkedHashMap<>()).values()) {
            if (a.state() == ExecutorApply.State.WAITING) {
                list.add(a);
            }
        }
        return list;
    }

    public synchronized void markDispatching(ExecutorApply apply) {
        apply.state(ExecutorApply.State.DISPATCHING);
    }

    /** 回到队列中原来的位置 */
    public synchronized void markWaiting(ExecutorApply apply) {
        apply.state(ExecutorApply.State.WAITING);
    }

    public synchronized void remove(ExecutorApply apply) {
        LinkedHashMap<String, ExecutorApply> q = queues.get(apply.pool());
        if (q != null) {
            q.remove(apply.key(), apply);
        }
    }

    public synchronized boolean cancel(String taskId, int stage) {
        String key = ExecutorApply.key(taskId, stage);
        boolean removed = false;
        for (LinkedHashMap<String, ExecutorApply> q : queues.values()) {
            ExecutorApply a = q.get(key);
            if (a != null && a.state() == ExecutorApply.State.WAITING) {
                q.remove(key);
                removed = true;
            }
        }
        return removed;
    }

    public synchronized int size(PoolKey pool) {
        LinkedHashMap<String, ExecutorApply> q = queues.get(pool);
        return q == null ? 0 : q.size();
    }

    public synchronized List<ExecutorApply> all(PoolKey pool) {
        return new ArrayList<>(queues.getOrDefault(pool, new LinkedHashMap<>()).values());
    }

    public synchronized void clear() {
        queues.clear();
    }
}
