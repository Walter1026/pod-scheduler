package com.xxx.sched.server.registry;

import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;

import java.util.List;

/** 资源池视图刷新后的回调（如 manager 消失检测） */
public interface PoolSnapshotListener {
    void onSnapshot(PoolKey pool, List<PodView> pods);
}
