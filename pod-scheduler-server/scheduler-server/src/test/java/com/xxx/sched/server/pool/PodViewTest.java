package com.xxx.sched.server.pool;

import com.alibaba.nacos.api.naming.pojo.Instance;
import com.xxx.agent.api.model.PodMetaKeys;
import com.xxx.agent.api.model.PodState;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PodViewTest {

    @Test
    void fromInstanceParsesCompleteMetadata() {
        Instance instance = new Instance();
        instance.setIp("10.1.2.3");
        instance.setPort(8080);
        Map<String, String> meta = new HashMap<>();
        meta.put(PodMetaKeys.POD_NAME, "exec-a-1");
        meta.put(PodMetaKeys.NODE_NAME, "node-gpu-1");
        meta.put(PodMetaKeys.ROLE, "executor");
        meta.put(PodMetaKeys.BOOT_ID, "boot-123");
        meta.put(PodMetaKeys.BUSY, "false");
        meta.put(PodMetaKeys.STATE, "IDLE");
        meta.put(PodMetaKeys.TASK_ID, "   ");
        meta.put(PodMetaKeys.STAGE, "2");
        meta.put(PodMetaKeys.MANAGER_ADDR, "http://10.1.2.9:8080");
        meta.put(PodMetaKeys.FAIL_TYPE, "");
        meta.put(PodMetaKeys.STATE_SINCE, "1700000000000");
        meta.put(PodMetaKeys.VERSION, "1.0.0");
        instance.setMetadata(meta);

        PodView view = PodView.fromInstance(new PoolKey("ALGO_A"), instance);

        assertThat(view.podName()).isEqualTo("exec-a-1");
        assertThat(view.ip()).isEqualTo("10.1.2.3");
        assertThat(view.port()).isEqualTo(8080);
        assertThat(view.baseUri()).isEqualTo(URI.create("http://10.1.2.3:8080"));
        assertThat(view.nodeName()).isEqualTo("node-gpu-1");
        assertThat(view.role()).isEqualTo("executor");
        assertThat(view.bootId()).isEqualTo("boot-123");
        assertThat(view.busy()).isFalse();
        assertThat(view.state()).isEqualTo(PodState.IDLE);
        assertThat(view.idle()).isTrue();
        assertThat(view.taskId()).isNull();
        assertThat(view.stage()).isEqualTo(2);
        assertThat(view.managerAddr()).isEqualTo("http://10.1.2.9:8080");
        assertThat(view.failType()).isNull();
        assertThat(view.stateSince()).isEqualTo(1700000000000L);
        assertThat(view.version()).isEqualTo("1.0.0");
    }

    @Test
    void fromInstanceHandlesMissingOrCorruptMetadataSafely() {
        Instance instance = new Instance();
        instance.setIp("10.9.9.9");
        instance.setPort(9090);
        instance.setMetadata(null);

        PodView view = PodView.fromInstance(PoolKey.MANAGER, instance);

        assertThat(view.podName()).isEqualTo("10.9.9.9:9090");
        assertThat(view.state()).isEqualTo(PodState.FAILED);
        assertThat(view.busy()).isTrue();
        assertThat(view.idle()).isFalse();
        assertThat(view.stage()).isNull();
        assertThat(view.stateSince()).isZero();
    }

    @Test
    void fromInstanceInfersBusyFromStateAndHandlesInvalidNumbersAndUnknownState() {
        Instance idleWithoutBusy = new Instance();
        idleWithoutBusy.setIp("10.0.0.1");
        idleWithoutBusy.setPort(8080);
        idleWithoutBusy.setMetadata(Map.of(
                PodMetaKeys.POD_NAME, "mgr-1",
                PodMetaKeys.STATE, "IDLE",
                PodMetaKeys.STAGE, "not-a-num",
                PodMetaKeys.STATE_SINCE, "bad-long"
        ));

        PodView v1 = PodView.fromInstance(PoolKey.MANAGER, idleWithoutBusy);
        assertThat(v1.busy()).isFalse();
        assertThat(v1.idle()).isTrue();
        assertThat(v1.stage()).isNull();
        assertThat(v1.stateSince()).isZero();

        Instance busyOverride = new Instance();
        busyOverride.setIp("10.0.0.2");
        busyOverride.setPort(8080);
        busyOverride.setMetadata(Map.of(
                PodMetaKeys.POD_NAME, "mgr-2",
                PodMetaKeys.STATE, "IDLE",
                PodMetaKeys.BUSY, "true"
        ));
        PodView v2 = PodView.fromInstance(PoolKey.MANAGER, busyOverride);
        assertThat(v2.busy()).isTrue();
        assertThat(v2.idle()).isFalse();

        Instance invalidState = new Instance();
        invalidState.setIp("10.0.0.3");
        invalidState.setPort(8080);
        invalidState.setMetadata(Map.of(
                PodMetaKeys.POD_NAME, "mgr-3",
                PodMetaKeys.STATE, "BOGUS_STATE"
        ));
        PodView v3 = PodView.fromInstance(PoolKey.MANAGER, invalidState);
        assertThat(v3.state()).isEqualTo(PodState.FAILED);
        assertThat(v3.busy()).isTrue();
        assertThat(v3.idle()).isFalse();
    }
}
