package com.xxx.agent.manager;

import com.alibaba.nacos.api.naming.pojo.Instance;
import com.xxx.agent.AgentTestFixtures;
import com.xxx.agent.api.ExecutorAgentClient;
import com.xxx.agent.api.dto.ExecutorAssignment;
import com.xxx.agent.api.dto.JobReport;
import com.xxx.agent.api.dto.JobStatusView;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.agent.api.model.PodMetaKeys;
import com.xxx.agent.api.model.PodState;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.core.NacosRegistrar;
import com.xxx.sched.api.SchedulerClient;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import com.xxx.sched.api.dto.ExecutorApplyRequest;
import com.xxx.sched.api.dto.FailType;
import com.xxx.sched.api.feign.NotLeaderException;
import com.xxx.sched.api.feign.PodBusyException;
import com.xxx.sched.api.feign.RemoteUnavailableException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExecutorWaiterTest {

    @TempDir
    Path tempDir;

    private SchedulerClient schedulerClient;
    private ExecutorAgentClient executorClient;
    private NacosRegistrar registrar;
    private ExecutorWaiter waiter;

    @BeforeEach
    void setUp() {
        schedulerClient = mock(SchedulerClient.class);
        executorClient = mock(ExecutorAgentClient.class);
        registrar = mock(NacosRegistrar.class);
        AgentPodProperties pod = AgentTestFixtures.managerPod();
        AgentProperties props = AgentTestFixtures.fastProps(tempDir.resolve("state.json").toString(), tempDir.toString());
        waiter = new ExecutorWaiter(schedulerClient, executorClient, registrar, pod, props);
    }

    private static ExecutorAssignment assignment(String taskId, int stage, String podName, String ip, String bootId) {
        return new ExecutorAssignment(taskId, stage, "ALGO_A", "task-executor-algo-a", podName, ip, 8080, "node-1", bootId);
    }

    private static Instance executorInstance(String podName, String bootId) {
        Instance i = new Instance();
        i.setIp("10.0.0.20");
        i.setPort(8080);
        i.setMetadata(Map.of(PodMetaKeys.POD_NAME, podName, PodMetaKeys.BOOT_ID, bootId));
        return i;
    }

    @Test
    void acquireAppliesReceivesAssignmentReservesAndCancelsApply() throws Exception {
        ExecutorAssignment assigned = assignment("t1", 1, "exec-1", "10.0.0.20", "boot-1");
        when(schedulerClient.applyExecutor(any(ExecutorApplyRequest.class))).thenAnswer(inv -> {
            waiter.onAssigned(assigned);
            return ApiResult.ok();
        });
        when(executorClient.reserve(eq(URI.create("http://10.0.0.20:8080")), any(ReserveRequest.class)))
                .thenReturn(ApiResult.ok());

        PodRef ref = waiter.acquire("t1", 1, () -> 12345L, () -> false);

        assertThat(ref).isNotNull();
        assertThat(ref.podName()).isEqualTo("exec-1");
        assertThat(ref.bootId()).isEqualTo("boot-1");
        verify(executorClient).reserve(eq(URI.create("http://10.0.0.20:8080")),
                eq(new ReserveRequest("t1", 1, "mgr-1", "http://10.0.0.10:8080", 12345L)));
        verify(schedulerClient).cancelApply("t1", 1);
    }

    @Test
    void acquireReappliesWhenReserveReturns409PodBusy() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        ExecutorAssignment first = assignment("t1", 1, "exec-busy", "10.0.0.21", "b1");
        ExecutorAssignment second = assignment("t1", 1, "exec-ok", "10.0.0.22", "b2");
        when(schedulerClient.applyExecutor(any())).thenAnswer(inv -> {
            int n = calls.incrementAndGet();
            waiter.onAssigned(n == 1 ? first : second);
            return ApiResult.ok();
        });
        when(executorClient.reserve(eq(URI.create("http://10.0.0.21:8080")), any()))
                .thenThrow(new PodBusyException("409 busy"));
        when(executorClient.reserve(eq(URI.create("http://10.0.0.22:8080")), any()))
                .thenReturn(ApiResult.ok());

        PodRef ref = waiter.acquire("t1", 1, () -> 5000L, () -> false);

        assertThat(ref.podName()).isEqualTo("exec-ok");
        verify(schedulerClient, times(2)).applyExecutor(any());
    }

    @Test
    void acquireRetriesAfterNotLeaderExceptionAndSucceeds() throws Exception {
        ExecutorAssignment assigned = assignment("t1", 1, "exec-1", "10.0.0.20", "b1");
        AtomicInteger calls = new AtomicInteger();
        when(schedulerClient.applyExecutor(any())).thenAnswer(inv -> {
            if (calls.incrementAndGet() == 1) {
                throw new NotLeaderException("standby");
            }
            waiter.onAssigned(assigned);
            return ApiResult.ok();
        });
        when(executorClient.reserve(any(), any())).thenReturn(ApiResult.ok());

        PodRef ref = waiter.acquire("t1", 1, () -> 5000L, () -> false);

        assertThat(ref.podName()).isEqualTo("exec-1");
        verify(schedulerClient, times(2)).applyExecutor(any());
    }

    @Test
    void acquireThrowsFlowExceptionOnRejectedOrStaleResponse() {
        when(schedulerClient.applyExecutor(any()))
                .thenReturn(ApiResult.error(ErrorCodes.STALE, "stage mismatch"));

        assertThatThrownBy(() -> waiter.acquire("t1", 1, () -> 5000L, () -> false))
                .isInstanceOf(FlowException.class)
                .extracting(e -> ((FlowException) e).failType())
                .isEqualTo(FailType.AGENT_ERROR);
    }

    @Test
    void acquireReturnsNullAndCancelsApplyWhenAbortIsTrue() throws Exception {
        PodRef ref = waiter.acquire("t1", 1, () -> 5000L, () -> true);

        assertThat(ref).isNull();
        verify(schedulerClient).cancelApply("t1", 1);
    }

    @Test
    void awaitReportReturnsDeliveredReportAndIgnoresUnexpectedPod() throws Exception {
        PodRef exec = new PodRef("exec-1", "10.0.0.20", 8080, "node-1", "boot-1", "task-executor-algo-a");
        // Acquire registers reports queue; or deliver after short delay
        JobReport wrongPod = new JobReport("t1", 1, "exec-other", "boot-x", true, null, null);
        JobReport expected = new JobReport("t1", 1, "exec-1", "boot-1", true, null, null);
        when(registrar.instances("task-executor-algo-a")).thenReturn(List.of(executorInstance("exec-1", "boot-1")));

        Thread sender = new Thread(() -> {
            try {
                Thread.sleep(20);
                waiter.onReport(wrongPod);
                waiter.onReport(expected);
            } catch (InterruptedException ignored) {
            }
        });
        sender.start();

        JobReport report = waiter.awaitReport("t1", 1, exec);
        sender.join(1000);

        assertThat(report).isEqualTo(expected);
    }

    @Test
    void awaitReportFallsBackToGetJobPolling() throws Exception {
        PodRef exec = new PodRef("exec-1", "10.0.0.20", 8080, "node-1", "boot-1", "task-executor-algo-a");
        when(registrar.instances("task-executor-algo-a")).thenReturn(List.of(executorInstance("exec-1", "boot-1")));
        when(executorClient.getJob(exec.uri(), "t1")).thenReturn(ApiResult.ok(
                new JobStatusView("t1", 1, JobStatusView.SUCCESS, PodState.IDLE, "boot-1", null, null, 1.0)));

        JobReport report = waiter.awaitReport("t1", 1, exec);

        assertThat(report.success()).isTrue();
        assertThat(report.podName()).isEqualTo("exec-1");
    }

    @Test
    void awaitReportThrowsExecutorLostAfterGraceWhenNacosGoneAndGetJobUnreachable() throws Exception {
        PodRef exec = new PodRef("exec-1", "10.0.0.20", 8080, "node-1", "boot-1", "task-executor-algo-a");
        when(registrar.instances("task-executor-algo-a")).thenReturn(List.of());
        when(executorClient.getJob(exec.uri(), "t1")).thenThrow(new RemoteUnavailableException("refused", null));

        assertThatThrownBy(() -> waiter.awaitReport("t1", 1, exec))
                .isInstanceOf(FlowException.class)
                .satisfies(e -> {
                    FlowException fe = (FlowException) e;
                    assertThat(fe.failType()).isEqualTo(FailType.EXECUTOR_LOST);
                    assertThat(fe.executor()).isEqualTo(exec);
                });
    }

    @Test
    void awaitReportThrowsExecutorLostAfterGraceWhenBootIdChanges() throws Exception {
        PodRef exec = new PodRef("exec-1", "10.0.0.20", 8080, "node-1", "boot-1", "task-executor-algo-a");
        when(registrar.instances("task-executor-algo-a")).thenReturn(List.of(executorInstance("exec-1", "boot-2")));
        when(executorClient.getJob(exec.uri(), "t1")).thenReturn(ApiResult.ok(
                new JobStatusView("t1", 1, JobStatusView.FAILED, PodState.FAILED, "boot-2", FailType.AGENT_RESTARTED, "restarted", null)));

        assertThatThrownBy(() -> waiter.awaitReport("t1", 1, exec))
                .isInstanceOf(FlowException.class)
                .extracting(e -> ((FlowException) e).failType())
                .isEqualTo(FailType.EXECUTOR_LOST);
    }

    @Test
    void awaitReportDoesNotDeclareLostWhenNacosGoneButGetJobIsReachable() throws Exception {
        PodRef exec = new PodRef("exec-1", "10.0.0.20", 8080, "node-1", "boot-1", "task-executor-algo-a");
        when(registrar.instances("task-executor-algo-a")).thenReturn(List.of());
        when(executorClient.getJob(exec.uri(), "t1")).thenReturn(ApiResult.ok(
                new JobStatusView("t1", 1, JobStatusView.RUNNING, PodState.RUNNING, "boot-1", null, null, 0.5)));

        JobReport expected = new JobReport("t1", 1, "exec-1", "boot-1", true, null, null);
        Thread sender = new Thread(() -> {
            try {
                Thread.sleep(90); // longer than 50ms grace
                waiter.onReport(expected);
            } catch (InterruptedException ignored) {
            }
        });
        sender.start();

        JobReport report = waiter.awaitReport("t1", 1, exec);
        sender.join(1000);

        assertThat(report).isEqualTo(expected);
    }
}
