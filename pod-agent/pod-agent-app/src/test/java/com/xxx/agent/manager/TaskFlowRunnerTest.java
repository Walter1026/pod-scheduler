package com.xxx.agent.manager;

import com.xxx.agent.AgentTestFixtures;
import com.xxx.agent.api.ExecutorAgentClient;
import com.xxx.agent.api.dto.JobReport;
import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.agent.task.AgentTask;
import com.xxx.agent.task.TaskRepository;
import com.xxx.sched.api.SchedulerClient;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.FailType;
import com.xxx.sched.api.dto.TaskReport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskFlowRunnerTest {

    @TempDir
    Path tempDir;

    private TaskRepository taskRepository;
    private OssLoader ossLoader;
    private ExecutorWaiter executorWaiter;
    private ExecutorAgentClient executorClient;
    private SchedulerClient schedulerClient;
    private PodStateHolder stateHolder;
    private AgentPodProperties pod;
    private ExecutorService ossExecutor;
    private TaskFlowRunner runner;

    @BeforeEach
    void setUp() {
        taskRepository = mock(TaskRepository.class);
        ossLoader = mock(OssLoader.class);
        executorWaiter = mock(ExecutorWaiter.class);
        executorClient = mock(ExecutorAgentClient.class);
        schedulerClient = mock(SchedulerClient.class);
        stateHolder = mock(PodStateHolder.class);
        pod = AgentTestFixtures.managerPod();
        AgentProperties props = AgentTestFixtures.fastProps(tempDir.resolve("state.json").toString(), tempDir.toString());
        ossExecutor = Executors.newSingleThreadExecutor();
        runner = new TaskFlowRunner(taskRepository, ossLoader, executorWaiter, executorClient, schedulerClient,
                stateHolder, pod, props, new TaskDirs(props), ossExecutor, ossExecutor);
    }

    @AfterEach
    void tearDown() {
        ossExecutor.shutdownNow();
    }

    @Test
    void runCompletesMultiStageTaskReportsSchedulerAndReturnsToIdle() throws Exception {
        PodRef exec1 = new PodRef("exec-a-1", "10.0.0.20", 8080, "n1", "b1", "task-executor-algo-a");
        PodRef exec2 = new PodRef("exec-b-1", "10.0.0.21", 8080, "n2", "b2", "task-executor-algo-b");
        when(taskRepository.getStage("t1")).thenReturn(1, 2, 3);
        when(taskRepository.find("t1")).thenReturn(Optional.of(new AgentTask("t1", "s3://b/p", 1024L, 1, "RUNNING", "mgr-1")));
        when(executorWaiter.acquire(eq("t1"), eq(1), any(), any())).thenReturn(exec1);
        when(executorWaiter.acquire(eq("t1"), eq(2), any(), any())).thenReturn(exec2);
        when(executorClient.dispatch(any(), any(JobRequest.class))).thenReturn(ApiResult.ok());
        when(executorWaiter.awaitReport("t1", 1, exec1)).thenReturn(new JobReport("t1", 1, "exec-a-1", "b1", true, null, null));
        when(executorWaiter.awaitReport("t1", 2, exec2)).thenReturn(new JobReport("t1", 2, "exec-b-1", "b2", true, null, null));
        when(schedulerClient.reportTask(any())).thenReturn(ApiResult.ok());

        runner.run("t1");

        verify(taskRepository).complete("t1", pod.name());
        ArgumentCaptor<TaskReport> captor = ArgumentCaptor.forClass(TaskReport.class);
        verify(schedulerClient).reportTask(captor.capture());
        assertThat(captor.getValue().success()).isTrue();
        assertThat(captor.getValue().stage()).isEqualTo(3);
        verify(stateHolder).toIdle("t1");
    }

    @Test
    void runUnreservesExecutorWhenOssLoadFailsBeforeDispatchAndMarksTaskFailed() throws Exception {
        PodRef exec1 = new PodRef("exec-a-1", "10.0.0.20", 8080, "n1", "b1", "task-executor-algo-a");
        when(taskRepository.getStage("t2")).thenReturn(1);
        doThrow(new FlowException(FailType.OSS_LOAD_FAILED, null, "download timeout"))
                .when(ossLoader).ensureLoaded("t2", 1);
        when(executorWaiter.acquire(eq("t2"), eq(1), any(), any())).thenReturn(exec1);
        when(schedulerClient.reportTask(any())).thenReturn(ApiResult.ok());

        runner.run("t2");

        verify(executorWaiter).unreserveQuietly(exec1, "t2");
        verify(executorClient, never()).dispatch(any(), any());
        verify(taskRepository).fail(eq("t2"), eq(pod.name()), eq(1), eq(FailType.OSS_LOAD_FAILED), any(), anyString());
        verify(stateHolder).toIdle("t2");
    }
}
