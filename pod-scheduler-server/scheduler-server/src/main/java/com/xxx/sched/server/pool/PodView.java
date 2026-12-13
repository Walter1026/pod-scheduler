package com.xxx.sched.server.pool;

import com.alibaba.nacos.api.naming.pojo.Instance;
import com.xxx.agent.api.model.PodMetaKeys;
import com.xxx.agent.api.model.PodState;

import java.net.URI;
import java.util.Map;

/** scheduler 视角的 Pod 快照，来自 Nacos 实例元数据 */
public record PodView(PoolKey pool,
                      String podName,
                      String ip,
                      int port,
                      String nodeName,
                      String role,
                      String bootId,
                      boolean busy,
                      PodState state,
                      String taskId,
                      Integer stage,
                      String managerAddr,
                      String failType,
                      long stateSince,
                      String version) {

    public URI baseUri() {
        return URI.create("http://" + ip + ":" + port);
    }

    /** scheduler 只根据 busy 判断能否分配；state 用于展示 */
    public boolean idle() {
        return !busy && state == PodState.IDLE;
    }

    public static PodView fromInstance(PoolKey pool, Instance instance) {
        Map<String, String> m = instance.getMetadata() == null ? Map.of() : instance.getMetadata();
        String podName = blankToNull(m.get(PodMetaKeys.POD_NAME));
        if (podName == null) {
            podName = instance.getIp() + ":" + instance.getPort();
        }
        PodState state = parseState(m.get(PodMetaKeys.STATE));
        String busyText = m.get(PodMetaKeys.BUSY);
        boolean busy = busyText == null ? state != PodState.IDLE : Boolean.parseBoolean(busyText);
        return new PodView(pool,
                podName,
                instance.getIp(),
                instance.getPort(),
                blankToNull(m.get(PodMetaKeys.NODE_NAME)),
                blankToNull(m.get(PodMetaKeys.ROLE)),
                blankToNull(m.get(PodMetaKeys.BOOT_ID)),
                busy,
                state,
                blankToNull(m.get(PodMetaKeys.TASK_ID)),
                parseInt(m.get(PodMetaKeys.STAGE)),
                blankToNull(m.get(PodMetaKeys.MANAGER_ADDR)),
                blankToNull(m.get(PodMetaKeys.FAIL_TYPE)),
                parseLong(m.get(PodMetaKeys.STATE_SINCE)),
                blankToNull(m.get(PodMetaKeys.VERSION)));
    }

    private static PodState parseState(String s) {
        if (s == null || s.isBlank()) {
            return PodState.FAILED;           // 元数据不完整的实例一律视为不可用
        }
        try {
            return PodState.valueOf(s);
        } catch (IllegalArgumentException e) {
            return PodState.FAILED;
        }
    }

    private static Integer parseInt(String s) {
        try {
            return s == null || s.isBlank() ? null : Integer.valueOf(s);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static long parseLong(String s) {
        try {
            return s == null || s.isBlank() ? 0L : Long.parseLong(s);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }
}
