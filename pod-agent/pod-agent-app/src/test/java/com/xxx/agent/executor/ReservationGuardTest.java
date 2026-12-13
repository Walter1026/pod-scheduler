package com.xxx.agent.executor;

import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.agent.AgentTestFixtures;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.agent.api.model.PodMetaKeys;
import com.xxx.agent.api.model.PodState;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.config.BootInfo;
import com.xxx.agent.core.NacosRegistrar;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.agent.core.StateFileStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

class ReservationGuardTest {

    @TempDir
    Path tempDir;

    private NacosRegistrar registrar;
    private PodStateHolder stateHolder;
    private ReservationGuard guard;

    @BeforeEach
    void setUp() {
        registrar = mock(NacosRegistrar.class);
        AgentPodProperties pod = AgentTestFixtures.executorPod();
        AgentProperties props = AgentTestFixtures.fastProps(tempDir.resolve("state.json").toString(), tempDir.toString());
        stateHolder = new PodStateHolder(
                new StateFileStore(tempDir.resolve("state.json"), new ObjectMapper()),
                registrar, pod, new BootInfo());
        stateHolder.registerNow();
        guard = new ReservationGuard(stateHolder, registrar, pod, props, mock(ScheduledExecutorService.class));
    }

    private static Instance managerInstance(String podName, String taskId) {
        Instance i = new Instance();
        i.setIp("10.0.0.10");
        i.setPort(8080);
        i.setMetadata(Map.of(PodMetaKeys.POD_NAME, podName, PodMetaKeys.TASK_ID, taskId));
        return i;
    }

    @Test
    void releasesReservationWhenPrepareDeadlinePlusGraceExceeded() {
        long expiredDeadline = System.currentTimeMillis() - 200; // grace is 50ms
        stateHolder.reserve(new ReserveRequest("t1", 1, "mgr-1", "http://10.0.0.10:8080", expiredDeadline));

        guard.check();

        assertThat(stateHolder.current().state()).isEqualTo(PodState.IDLE);
    }

    @Test
    void releasesAfterTwoConsecutiveStrikesWhenManagerGoneAndResetsWhenManagerReturns() throws Exception {
        long futureDeadline = System.currentTimeMillis() + 60_000;
        stateHolder.reserve(new ReserveRequest("t1", 1, "mgr-1", "http://10.0.0.10:8080", futureDeadline));

        // 1st strike: manager gone -> still RESERVED
        doReturn(List.of()).when(registrar).instances("task-manager-agent");
        guard.check();
        assertThat(stateHolder.current().state()).isEqualTo(PodState.RESERVED);

        // Nacos error does not add a strike
        doThrow(new NacosException(500, "down")).when(registrar).instances("task-manager-agent");
        guard.check();
        assertThat(stateHolder.current().state()).isEqualTo(PodState.RESERVED);

        // Manager returns with matching task -> resets strikes
        doReturn(List.of(managerInstance("mgr-1", "t1"))).when(registrar).instances("task-manager-agent");
        guard.check();
        assertThat(stateHolder.current().state()).isEqualTo(PodState.RESERVED);

        // Now manager holds a different task -> 2 strikes releases reservation
        doReturn(List.of(managerInstance("mgr-1", "other-task"))).when(registrar).instances("task-manager-agent");
        guard.check();
        assertThat(stateHolder.current().state()).isEqualTo(PodState.RESERVED);
        guard.check();
        assertThat(stateHolder.current().state()).isEqualTo(PodState.IDLE);
    }
}
