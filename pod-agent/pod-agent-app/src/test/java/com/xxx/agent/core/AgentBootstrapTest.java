package com.xxx.agent.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.agent.AgentTestFixtures;
import com.xxx.agent.api.model.PodState;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.config.BootInfo;
import com.xxx.agent.executor.AlgorithmClient;
import com.xxx.agent.task.ExecRecordRepository;
import com.xxx.agent.task.TaskRepository;
import com.xxx.sched.api.dto.FailType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AgentBootstrapTest {

    @TempDir
    Path tempDir;

    private StateFileStore stateFile;
    private NacosRegistrar registrar;
    private TaskRepository taskRepository;
    private ExecRecordRepository recordRepository;
    private AlgorithmClient algorithmClient;
    private ScheduledExecutorService scheduler;
    private BootInfo bootInfo;
    private AgentProperties props;

    @BeforeEach
    void setUp() {
        Path file = tempDir.resolve("state.json");
        stateFile = new StateFileStore(file, new ObjectMapper());
        registrar = mock(NacosRegistrar.class);
        taskRepository = mock(TaskRepository.class);
        recordRepository = mock(ExecRecordRepository.class);
        algorithmClient = mock(AlgorithmClient.class);
        scheduler = mock(ScheduledExecutorService.class);
        bootInfo = new BootInfo();
        props = AgentTestFixtures.fastProps(file.toString(), tempDir.toString());
    }

    private PodStateHolder holder(AgentPodProperties pod) {
        return new PodStateHolder(stateFile, registrar, pod, bootInfo);
    }

    private AgentBootstrap bootstrap(AgentPodProperties pod, PodStateHolder holder) {
        return new AgentBootstrap(stateFile, holder, registrar, taskRepository, recordRepository,
                algorithmClient, pod, props, bootInfo, scheduler);
    }

    @Test
    void managerRestoreMarksRunningTaskAsManagerLostAndBecomesIdle() {
        AgentPodProperties pod = AgentTestFixtures.managerPod();
        PodStateHolder holder = holder(pod);
        stateFile.write(PodStateSnapshot.idle("old-boot").toRunning("task-1", 2, pod.name(), pod.baseAddr()));
        when(taskRepository.getStage("task-1")).thenReturn(2);
        when(taskRepository.fail(eq("task-1"), eq(pod.name()), eq(2), eq(FailType.MANAGER_LOST), isNull(), anyString()))
                .thenReturn(true);

        bootstrap(pod, holder).restore();

        verify(taskRepository).fail(eq("task-1"), eq(pod.name()), eq(2), eq(FailType.MANAGER_LOST), isNull(), anyString());
        assertThat(holder.current().state()).isEqualTo(PodState.IDLE);
        assertThat(holder.current().taskId()).isNull();
        assertThat(holder.current().bootId()).isEqualTo(bootInfo.bootId());
    }

    @Test
    void managerRestorePreservesDrainedState() {
        AgentPodProperties pod = AgentTestFixtures.managerPod();
        PodStateHolder holder = holder(pod);
        stateFile.write(PodStateSnapshot.idle("old-boot").withDraining());

        bootstrap(pod, holder).restore();

        verify(taskRepository, never()).fail(anyString(), anyString(), anyInt(), any(), any(), anyString());
        assertThat(holder.current().state()).isEqualTo(PodState.DRAINED);
    }

    @Test
    void executorRestoreMarksRunningAsFailedAgentRestarted() {
        AgentPodProperties pod = AgentTestFixtures.executorPod();
        PodStateHolder holder = holder(pod);
        stateFile.write(PodStateSnapshot.idle("old-boot").toRunning("task-9", 1, "mgr-1", "http://10.0.0.10:8080"));
        when(recordRepository.failRunningForPod(eq(pod.name()), eq(FailType.AGENT_RESTARTED), anyString())).thenReturn(1);

        bootstrap(pod, holder).restore();

        verify(recordRepository).failRunningForPod(eq(pod.name()), eq(FailType.AGENT_RESTARTED), anyString());
        assertThat(holder.current().state()).isEqualTo(PodState.FAILED);
        assertThat(holder.current().failType()).isEqualTo(FailType.AGENT_RESTARTED.name());
        assertThat(holder.current().taskId()).isEqualTo("task-9");
        assertThat(holder.current().bootId()).isEqualTo(bootInfo.bootId());
    }

    @Test
    void executorRestoreMarksReservedAsFailedAgentRestarted() {
        AgentPodProperties pod = AgentTestFixtures.executorPod();
        PodStateHolder holder = holder(pod);
        stateFile.write(PodStateSnapshot.idle("old-boot").toReserved("task-8", 1, "mgr-1", "http://10.0.0.10:8080", 9999L));

        bootstrap(pod, holder).restore();

        verify(recordRepository).failRunningForPod(eq(pod.name()), eq(FailType.AGENT_RESTARTED), anyString());
        assertThat(holder.current().state()).isEqualTo(PodState.FAILED);
        assertThat(holder.current().failType()).isEqualTo(FailType.AGENT_RESTARTED.name());
    }

    @Test
    void executorRestoreKeepsExistingFailedStateWithoutUpdatingRecords() {
        AgentPodProperties pod = AgentTestFixtures.executorPod();
        PodStateHolder holder = holder(pod);
        PodStateSnapshot failed = PodStateSnapshot.idle("old-boot")
                .toRunning("task-7", 1, "mgr-1", "http://10.0.0.10:8080")
                .toFailed(FailType.ALGO_STALLED.name(), "stalled");
        stateFile.write(failed);

        bootstrap(pod, holder).restore();

        verify(recordRepository, never()).failRunningForPod(anyString(), any(), anyString());
        assertThat(holder.current().state()).isEqualTo(PodState.FAILED);
        assertThat(holder.current().failType()).isEqualTo(FailType.ALGO_STALLED.name());
        assertThat(holder.current().bootId()).isEqualTo(bootInfo.bootId());
    }
}
