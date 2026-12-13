package com.xxx.agent.executor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.agent.AgentTestFixtures;
import com.xxx.agent.api.ManagerAgentClient;
import com.xxx.agent.api.dto.JobReport;
import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.api.dto.JobStatusView;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.agent.api.model.PodState;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.config.BootInfo;
import com.xxx.agent.core.NacosRegistrar;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.agent.core.StateFileStore;
import com.xxx.agent.manager.TaskDirs;
import com.xxx.agent.task.ExecRecordRepository;
import com.xxx.agent.task.TaskRepository;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.FailType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobRunnerTest {

    @TempDir
    Path tempDir;

    private AlgorithmClient algorithmClient;
    private PodStateHolder stateHolder;
    private ExecRecordRepository recordRepository;
    private TaskRepository taskRepository;
    private ManagerAgentClient managerClient;
    private AgentPodProperties pod;
    private AgentProperties props;
    private BootInfo bootInfo;
    private JobRunner runner;

    @BeforeEach
    void setUp() {
        algorithmClient = mock(AlgorithmClient.class);
        pod = AgentTestFixtures.executorPod();
        props = AgentTestFixtures.fastProps(tempDir.resolve("state.json").toString(), tempDir.toString());
        bootInfo = new BootInfo();
        stateHolder = new PodStateHolder(
                new StateFileStore(tempDir.resolve("state.json"), new ObjectMapper()),
                mock(NacosRegistrar.class), pod, bootInfo);
        stateHolder.registerNow();
        recordRepository = mock(ExecRecordRepository.class);
        taskRepository = mock(TaskRepository.class);
        managerClient = mock(ManagerAgentClient.class);
        runner = new JobRunner(algorithmClient, stateHolder, recordRepository, taskRepository, managerClient,
                pod, props, bootInfo, new TaskDirs(props), mock(ExecutorService.class));
    }

    private static JobRequest job(String taskId, int stage) {
        return new JobRequest(taskId, stage, "mgr-1", "http://10.0.0.10:8080", "/in", "/out", 1024L);
    }

    @Test
    void monitorReturnsSuccessWhenAlgorithmSucceeds() throws Exception {
        JobRequest j = job("t-ok", 1);
        when(algorithmClient.status("t-ok"))
                .thenReturn(new AlgoStatus("t-ok", AlgoStatus.RUNNING, 0.5, 50L, null))
                .thenReturn(new AlgoStatus("t-ok", AlgoStatus.SUCCEEDED, 1.0, 100L, null));

        JobOutcome outcome = runner.monitor(j, Duration.ofSeconds(5), Duration.ofSeconds(5));

        assertThat(outcome.succeeded()).isTrue();
        assertThat(outcome.failType()).isNull();
    }

    @Test
    void monitorReturnsAlgoFailedWhenAlgorithmReturnsFailed() throws Exception {
        JobRequest j = job("t-fail", 1);
        when(algorithmClient.status("t-fail"))
                .thenReturn(new AlgoStatus("t-fail", AlgoStatus.FAILED, 0.4, 40L, "corrupt frame"));

        JobOutcome outcome = runner.monitor(j, Duration.ofSeconds(5), Duration.ofSeconds(5));

        assertThat(outcome.succeeded()).isFalse();
        assertThat(outcome.failType()).isEqualTo(FailType.ALGO_FAILED);
        assertThat(outcome.message()).isEqualTo("corrupt frame");
    }

    @Test
    void monitorReturnsAlgoStalledWhenProgressStopsChanging() throws Exception {
        JobRequest j = job("t-stall", 1);
        when(algorithmClient.status("t-stall"))
                .thenReturn(new AlgoStatus("t-stall", AlgoStatus.RUNNING, 0.3, 30L, null));

        JobOutcome outcome = runner.monitor(j, Duration.ofSeconds(5), Duration.ofMillis(45));

        assertThat(outcome.succeeded()).isFalse();
        assertThat(outcome.failType()).isEqualTo(FailType.ALGO_STALLED);
    }

    @Test
    void monitorReturnsAlgoTimeoutWhenProgressAdvancesPastTimeout() throws Exception {
        JobRequest j = job("t-slow", 1);
        AtomicInteger frames = new AtomicInteger();
        when(algorithmClient.status("t-slow")).thenAnswer(inv -> {
            int f = frames.incrementAndGet();
            return new AlgoStatus("t-slow", AlgoStatus.RUNNING, f * 0.001, (long) f, null);
        });

        JobOutcome outcome = runner.monitor(j, Duration.ofMillis(55), Duration.ofSeconds(5));

        assertThat(outcome.succeeded()).isFalse();
        assertThat(outcome.failType()).isEqualTo(FailType.ALGO_TIMEOUT);
    }

    @Test
    void monitorReturnsAlgoCrashedOn404TaskNotFound() throws Exception {
        JobRequest j = job("t-404", 1);
        when(algorithmClient.status("t-404")).thenThrow(new AlgorithmClient.AlgoTaskNotFoundException("t-404"));

        JobOutcome outcome = runner.monitor(j, Duration.ofSeconds(5), Duration.ofSeconds(5));

        assertThat(outcome.succeeded()).isFalse();
        assertThat(outcome.failType()).isEqualTo(FailType.ALGO_CRASHED);
    }

    @Test
    void monitorReturnsAlgoCrashedAfterConsecutiveUnreachableThresholdAndResetsOnSuccess() throws Exception {
        JobRequest j = job("t-crash", 1);
        // 2 failures (< threshold 3), then 1 success (resets counter), then 3 consecutive failures -> ALGO_CRASHED
        when(algorithmClient.status("t-crash"))
                .thenThrow(new AlgorithmClient.AlgorithmUnavailableException("err1", null))
                .thenThrow(new AlgorithmClient.AlgorithmUnavailableException("err2", null))
                .thenReturn(new AlgoStatus("t-crash", AlgoStatus.RUNNING, 0.2, 20L, null))
                .thenThrow(new AlgorithmClient.AlgorithmUnavailableException("err3", null))
                .thenThrow(new AlgorithmClient.AlgorithmUnavailableException("err4", null))
                .thenThrow(new AlgorithmClient.AlgorithmUnavailableException("err5", null));

        JobOutcome outcome = runner.monitor(j, Duration.ofSeconds(5), Duration.ofSeconds(5));

        assertThat(outcome.succeeded()).isFalse();
        assertThat(outcome.failType()).isEqualTo(FailType.ALGO_CRASHED);
        verify(algorithmClient, times(6)).status("t-crash");
    }

    @Test
    void advanceStageWithRetryHandlesFirstSuccessAlreadyAdvancedConflictAndTransientErrors() {
        JobRequest j = job("t-adv", 1);

        // 1. Direct CAS success
        when(taskRepository.advanceStage("t-adv", 1, 2)).thenReturn(true);
        runner.advanceStageWithRetry(j);

        // 2. CAS false, but DB already at stage+1 (idempotent)
        when(taskRepository.advanceStage("t-adv", 1, 2)).thenReturn(false);
        when(taskRepository.getStage("t-adv")).thenReturn(2);
        runner.advanceStageWithRetry(j);

        // 3. CAS false, DB at unexpected stage -> StageUpdateException immediately (no retry)
        when(taskRepository.getStage("t-adv")).thenReturn(3);
        assertThatThrownBy(() -> runner.advanceStageWithRetry(j))
                .isInstanceOf(StageUpdateException.class)
                .hasMessageContaining("stage CAS failed");

        // 4. Transient DB error then succeeds on retry
        when(taskRepository.advanceStage("t-adv", 1, 2))
                .thenThrow(new RuntimeException("db timeout"))
                .thenReturn(true);
        runner.advanceStageWithRetry(j);

        // 5. Exhausts all 3 retries -> StageUpdateException
        when(taskRepository.advanceStage("t-adv", 1, 2))
                .thenThrow(new RuntimeException("db down"));
        assertThatThrownBy(() -> runner.advanceStageWithRetry(j))
                .isInstanceOf(StageUpdateException.class)
                .hasMessageContaining("after retries");
    }

    @Test
    void executeSuccessAdvancesStageReportsManagerAndReturnsToIdle() {
        JobRequest j = job("t-run-ok", 1);
        stateHolder.reserve(new ReserveRequest("t-run-ok", 1, "mgr-1", "http://10.0.0.10:8080", 999999L));
        stateHolder.toRunning(j);
        when(recordRepository.start(eq(j), eq(pod.name()), eq(pod.ip()), eq(pod.node()), eq(bootInfo.bootId()), anyInt(), anyString()))
                .thenReturn(101L);
        when(algorithmClient.status("t-run-ok"))
                .thenReturn(new AlgoStatus("t-run-ok", AlgoStatus.SUCCEEDED, 1.0, 100L, null));
        when(taskRepository.advanceStage("t-run-ok", 1, 2)).thenReturn(true);
        when(managerClient.reportJob(any(), any())).thenReturn(ApiResult.ok());

        runner.execute(j);

        assertThat(stateHolder.current().state()).isEqualTo(PodState.IDLE);
        verify(recordRepository).finish(101L, ExecRecordRepository.SUCCESS, null, null);
        ArgumentCaptor<JobReport> captor = ArgumentCaptor.forClass(JobReport.class);
        verify(managerClient).reportJob(eq(URI.create("http://10.0.0.10:8080")), captor.capture());
        assertThat(captor.getValue().success()).isTrue();
        assertThat(runner.view("t-run-ok").result()).isEqualTo(JobStatusView.SUCCESS);
    }

    @Test
    void executeFailureFreezesPodAndReportsFailureWithoutReturningToIdle() {
        JobRequest j = job("t-run-fail", 1);
        stateHolder.reserve(new ReserveRequest("t-run-fail", 1, "mgr-1", "http://10.0.0.10:8080", 999999L));
        stateHolder.toRunning(j);
        when(recordRepository.start(eq(j), anyString(), anyString(), anyString(), anyString(), anyInt(), anyString()))
                .thenReturn(102L);
        when(algorithmClient.status("t-run-fail"))
                .thenReturn(new AlgoStatus("t-run-fail", AlgoStatus.FAILED, 0.2, 20L, "oom"));
        when(managerClient.reportJob(any(), any())).thenReturn(ApiResult.ok());

        runner.execute(j);

        assertThat(stateHolder.current().state()).isEqualTo(PodState.FAILED);
        assertThat(stateHolder.current().failType()).isEqualTo(FailType.ALGO_FAILED.name());
        verify(recordRepository).finish(102L, ExecRecordRepository.FAILED, FailType.ALGO_FAILED, "oom");
        ArgumentCaptor<JobReport> captor = ArgumentCaptor.forClass(JobReport.class);
        verify(managerClient).reportJob(eq(URI.create("http://10.0.0.10:8080")), captor.capture());
        assertThat(captor.getValue().success()).isFalse();
        assertThat(captor.getValue().failType()).isEqualTo(FailType.ALGO_FAILED);
        assertThat(runner.view("t-run-fail").podState()).isEqualTo(PodState.FAILED);
    }
}
