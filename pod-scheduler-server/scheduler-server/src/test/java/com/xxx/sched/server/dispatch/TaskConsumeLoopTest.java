package com.xxx.sched.server.dispatch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.agent.api.ManagerAgentClient;
import com.xxx.agent.api.dto.AssignResult;
import com.xxx.agent.api.dto.AssignTaskRequest;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.feign.PodBusyException;
import com.xxx.sched.api.feign.RemoteUnavailableException;
import com.xxx.sched.server.SchedulerTestFixtures;
import com.xxx.sched.server.config.MqClients;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.leader.LeaderElector;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.task.Task;
import com.xxx.sched.server.task.TaskService;
import com.xxx.sched.server.task.TaskStatus;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageId;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;

import static com.xxx.sched.server.SchedulerTestFixtures.idlePod;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskConsumeLoopTest {

    private PodPool podPool;
    private TaskService taskService;
    private ManagerAgentClient managerClient;
    private LeaderElector leaderElector;
    private DispatchSignal signal;
    private SimpleConsumer consumer;
    private TaskConsumeLoop consumeLoop;
    private SchedulerProperties props;

    @BeforeEach
    void setUp() {
        props = SchedulerTestFixtures.defaultProps();
        podPool = new PodPool(props);
        taskService = mock(TaskService.class);
        managerClient = mock(ManagerAgentClient.class);
        leaderElector = mock(LeaderElector.class);
        when(leaderElector.isLeader()).thenReturn(true);
        signal = spy(new DispatchSignal());
        consumer = mock(SimpleConsumer.class);
        consumeLoop = new TaskConsumeLoop(mock(MqClients.class), podPool, taskService, managerClient,
                leaderElector, signal, mock(ExecutorService.class), props, new ObjectMapper());
    }

    private static MessageView msg(String json) {
        MessageView mv = mock(MessageView.class);
        when(mv.getBody()).thenReturn(ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)));
        when(mv.getMessageId()).thenReturn(mock(MessageId.class));
        return mv;
    }

    private static Task task(String taskId, TaskStatus status) {
        return new Task(taskId, "s3://bucket/p", null, 1, status, null, null, null, null, null,
                null, null, null, null, 0, null, null, null, null);
    }

    @Test
    void invalidMessageIsAckedAndDropped() throws Exception {
        MessageView mv = msg("not-json");

        consumeLoop.handle(consumer, mv);

        verify(consumer).ack(mv);
        verify(taskService, never()).createFromSourceIfAbsent(any());
    }

    @Test
    void nonWaitingTaskIsAckedWithoutReservingOrCallingManager() throws Exception {
        MessageView mv = msg("{\"taskId\":\"t-done\"}");
        podPool.replace(PoolKey.MANAGER, List.of(idlePod(PoolKey.MANAGER, "mgr-1", 100L)));
        when(taskService.createFromSourceIfAbsent("t-done")).thenReturn(task("t-done", TaskStatus.COMPLETED));

        consumeLoop.handle(consumer, mv);

        verify(consumer).ack(mv);
        verify(managerClient, never()).assignTask(any(), any());
        assertThat(podPool.isReserved("mgr-1")).isFalse();
    }

    @Test
    void noIdleManagerDelaysMessageWithRetryDelay() throws Exception {
        MessageView mv = msg("{\"taskId\":\"t-wait\"}");
        podPool.replace(PoolKey.MANAGER, List.of());
        when(taskService.createFromSourceIfAbsent("t-wait")).thenReturn(task("t-wait", TaskStatus.WAITING));

        consumeLoop.handle(consumer, mv);

        verify(consumer).changeInvisibleDuration(mv, props.dispatch().retryDelay());
        verify(consumer, never()).ack(any());
        verify(managerClient, never()).assignTask(any(), any());
    }

    @Test
    void steppedDownLeaderDelaysMessageWithoutReserving() throws Exception {
        MessageView mv = msg("{\"taskId\":\"t-wait\"}");
        podPool.replace(PoolKey.MANAGER, List.of(idlePod(PoolKey.MANAGER, "mgr-1", 100L)));
        when(taskService.createFromSourceIfAbsent("t-wait")).thenReturn(task("t-wait", TaskStatus.WAITING));
        when(leaderElector.isLeader()).thenReturn(false);

        consumeLoop.handle(consumer, mv);

        verify(consumer).changeInvisibleDuration(mv, props.dispatch().retryDelay());
        verify(consumer, never()).ack(any());
        assertThat(podPool.isReserved("mgr-1")).isFalse();
    }

    @Test
    void acceptedAssignmentKeepsReservationAndAcksMessage() throws Exception {
        MessageView mv = msg("{\"taskId\":\"t-1\"}");
        podPool.replace(PoolKey.MANAGER, List.of(idlePod(PoolKey.MANAGER, "mgr-1", 100L)));
        when(taskService.createFromSourceIfAbsent("t-1")).thenReturn(task("t-1", TaskStatus.WAITING));
        when(managerClient.assignTask(eq(URI.create("http://10.0.0.1:8080")), eq(new AssignTaskRequest("t-1", "mgr-1"))))
                .thenReturn(ApiResult.ok(AssignResult.ACCEPTED));

        consumeLoop.handle(consumer, mv);

        verify(consumer).ack(mv);
        verify(consumer, never()).changeInvisibleDuration(any(), any());
        assertThat(podPool.isReserved("mgr-1")).isTrue();
    }

    @Test
    void taskNotWaitingResultUnreservesManagerAndAcksMessage() throws Exception {
        MessageView mv = msg("{\"taskId\":\"t-1\"}");
        podPool.replace(PoolKey.MANAGER, List.of(idlePod(PoolKey.MANAGER, "mgr-1", 100L)));
        when(taskService.createFromSourceIfAbsent("t-1")).thenReturn(task("t-1", TaskStatus.WAITING));
        when(managerClient.assignTask(any(), any())).thenReturn(ApiResult.ok(AssignResult.TASK_NOT_WAITING));

        consumeLoop.handle(consumer, mv);

        verify(consumer).ack(mv);
        assertThat(podPool.isReserved("mgr-1")).isFalse();
        assertThat(podPool.idleCount(PoolKey.MANAGER)).isEqualTo(1);
    }

    @Test
    void podBusy409UnreservesMarksSuspectDelaysAndWakesSignal() throws Exception {
        MessageView mv = msg("{\"taskId\":\"t-1\"}");
        podPool.replace(PoolKey.MANAGER, List.of(idlePod(PoolKey.MANAGER, "mgr-1", 100L)));
        when(taskService.createFromSourceIfAbsent("t-1")).thenReturn(task("t-1", TaskStatus.WAITING));
        when(managerClient.assignTask(any(), any())).thenThrow(new PodBusyException("409 busy"));

        consumeLoop.handle(consumer, mv);

        assertThat(podPool.isReserved("mgr-1")).isFalse();
        // Suspected for 30s -> idleCount is 0
        assertThat(podPool.idleCount(PoolKey.MANAGER)).isZero();
        verify(consumer).changeInvisibleDuration(mv, props.dispatch().retryDelay());
        verify(consumer, never()).ack(any());
        verify(signal).wake();
    }

    @Test
    void remoteUnavailableUnreservesMarksSuspectDelaysAndWakesSignal() throws Exception {
        MessageView mv = msg("{\"taskId\":\"t-1\"}");
        podPool.replace(PoolKey.MANAGER, List.of(idlePod(PoolKey.MANAGER, "mgr-1", 100L)));
        when(taskService.createFromSourceIfAbsent("t-1")).thenReturn(task("t-1", TaskStatus.WAITING));
        when(managerClient.assignTask(any(), any())).thenThrow(new RemoteUnavailableException("down", null));

        consumeLoop.handle(consumer, mv);

        assertThat(podPool.isReserved("mgr-1")).isFalse();
        assertThat(podPool.idleCount(PoolKey.MANAGER)).isZero();
        verify(consumer).changeInvisibleDuration(mv, Duration.ofSeconds(5));
        verify(signal).wake();
    }
}
