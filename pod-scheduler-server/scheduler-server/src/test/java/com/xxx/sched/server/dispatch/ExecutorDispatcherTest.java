package com.xxx.sched.server.dispatch;

import com.xxx.agent.api.ManagerAgentClient;
import com.xxx.agent.api.dto.ExecutorAssignment;
import com.xxx.agent.api.model.PodState;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import com.xxx.sched.api.feign.RemoteUnavailableException;
import com.xxx.sched.server.SchedulerTestFixtures;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.leader.LeaderElector;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.pool.PoolResolver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import static com.xxx.sched.server.SchedulerTestFixtures.ALGO_A;
import static com.xxx.sched.server.SchedulerTestFixtures.ALGO_B;
import static com.xxx.sched.server.SchedulerTestFixtures.busyPod;
import static com.xxx.sched.server.SchedulerTestFixtures.idlePod;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExecutorDispatcherTest {

    private ExecutorApplyQueue applyQueue;
    private PodPool podPool;
    private PoolResolver poolResolver;
    private ManagerAgentClient managerClient;
    private LeaderElector leaderElector;
    private DispatchSignal signal;
    private ExecutorService directExecutor;

    @BeforeEach
    void setUp() {
        applyQueue = new ExecutorApplyQueue();
        SchedulerProperties props = SchedulerTestFixtures.defaultProps();
        podPool = new PodPool(props);
        poolResolver = new PoolResolver(props);
        managerClient = mock(ManagerAgentClient.class);
        leaderElector = mock(LeaderElector.class);
        signal = spy(new DispatchSignal());
        directExecutor = directExecutor();
    }

    private ExecutorDispatcher newDispatcher(SchedulerProperties props) {
        return new ExecutorDispatcher(applyQueue, podPool, new PoolResolver(props),
                managerClient, leaderElector, signal, directExecutor, props);
    }

    @Test
    void dispatchOnceAssignsPodNotifiesManagerAndRemovesApply() {
        SchedulerProperties props = SchedulerTestFixtures.defaultProps();
        ExecutorDispatcher dispatcher = newDispatcher(props);
        podPool.replace(ALGO_A, List.of(idlePod(ALGO_A, "exec-a-1", 100L)));
        applyQueue.offer(ALGO_A, "task-1", 1, "mgr-1", "http://10.0.0.10:8080");
        when(managerClient.executorAssigned(any(), any())).thenReturn(ApiResult.ok());

        dispatcher.dispatchOnce();

        ArgumentCaptor<ExecutorAssignment> captor = ArgumentCaptor.forClass(ExecutorAssignment.class);
        verify(managerClient).executorAssigned(eq(URI.create("http://10.0.0.10:8080")), captor.capture());
        ExecutorAssignment sent = captor.getValue();
        assertThat(sent.taskId()).isEqualTo("task-1");
        assertThat(sent.stage()).isEqualTo(1);
        assertThat(sent.pool()).isEqualTo("ALGO_A");
        assertThat(sent.service()).isEqualTo("task-executor-algo-a");
        assertThat(sent.podName()).isEqualTo("exec-a-1");

        // Apply removed; reservation remains in PodPool until Nacos shows pod busy
        assertThat(applyQueue.size(ALGO_A)).isZero();
        assertThat(podPool.isReserved("exec-a-1")).isTrue();
    }

    @Test
    void notifyManagerFailureUnreservesPodRequeuesInOriginalPositionAndWakesSignal() {
        SchedulerProperties props = SchedulerTestFixtures.defaultProps();
        ExecutorDispatcher dispatcher = newDispatcher(props);
        PodView pod = idlePod(ALGO_A, "exec-a-1", 100L);
        podPool.replace(ALGO_A, List.of(pod));

        ExecutorApply a1 = applyQueue.offer(ALGO_A, "task-1", 1, "mgr-1", "http://10.0.0.1:8080");
        ExecutorApply a2 = applyQueue.offer(ALGO_A, "task-2", 1, "mgr-2", "http://10.0.0.2:8080");
        podPool.reserve(ALGO_A, "task-1");
        applyQueue.markDispatching(a1);

        when(managerClient.executorAssigned(any(), any()))
                .thenThrow(new RemoteUnavailableException("timeout", null));

        dispatcher.notifyManager(a1, pod);

        assertThat(podPool.isReserved("exec-a-1")).isFalse();
        assertThat(a1.state()).isEqualTo(ExecutorApply.State.WAITING);
        assertThat(applyQueue.waiting(ALGO_A)).containsExactly(a1, a2);
        verify(signal).wake();
    }

    @Test
    void notifyManagerNonOkResultUnreservesPodDropsApplyAndWakesSignal() {
        SchedulerProperties props = SchedulerTestFixtures.defaultProps();
        ExecutorDispatcher dispatcher = newDispatcher(props);
        PodView pod = idlePod(ALGO_A, "exec-a-1", 100L);
        podPool.replace(ALGO_A, List.of(pod));

        ExecutorApply a1 = applyQueue.offer(ALGO_A, "task-1", 1, "mgr-1", "http://10.0.0.1:8080");
        podPool.reserve(ALGO_A, "task-1");
        applyQueue.markDispatching(a1);

        when(managerClient.executorAssigned(any(), any()))
                .thenReturn(ApiResult.error(ErrorCodes.REJECTED, "not expecting"));

        dispatcher.notifyManager(a1, pod);

        assertThat(podPool.isReserved("exec-a-1")).isFalse();
        assertThat(applyQueue.size(ALGO_A)).isZero();
        verify(signal).wake();
    }

    @Test
    void dispatchOnceDropsStaleApplyWithoutReservingPod() throws InterruptedException {
        SchedulerProperties props = SchedulerTestFixtures.props(
                Duration.ofSeconds(60), Duration.ofMillis(20), Duration.ofSeconds(30), Duration.ofSeconds(10));
        podPool = new PodPool(props);
        ExecutorDispatcher dispatcher = newDispatcher(props);
        podPool.replace(ALGO_A, List.of(idlePod(ALGO_A, "exec-a-1", 100L)));
        applyQueue.offer(ALGO_A, "task-stale", 1, "mgr-1", "http://10.0.0.1:8080");

        Thread.sleep(35);
        dispatcher.dispatchOnce();

        assertThat(applyQueue.size(ALGO_A)).isZero();
        assertThat(podPool.isReserved("exec-a-1")).isFalse();
        verify(managerClient, never()).executorAssigned(any(), any());
    }

    @Test
    void managerStillOwnsChecksPodPoolAfterRecentWindow() {
        SchedulerProperties props = SchedulerTestFixtures.defaultProps();
        ExecutorDispatcher dispatcher = newDispatcher(props);
        ExecutorApply apply = applyQueue.offer(ALGO_A, "task-1", 1, "mgr-1", "http://10.0.0.1:8080");

        // Within 10s recent window: trusted even before Nacos view updates
        assertThat(dispatcher.managerStillOwns(apply, apply.lastSeenMillis() + 5_000)).isTrue();

        // After 10s recent window: must exist in MANAGER pool with matching taskId
        long later = apply.lastSeenMillis() + 15_000;
        assertThat(dispatcher.managerStillOwns(apply, later)).isFalse();

        podPool.replace(PoolKey.MANAGER, List.of(
                busyPod(PoolKey.MANAGER, "mgr-1", PodState.RUNNING, "other-task", "b1", 100L)));
        assertThat(dispatcher.managerStillOwns(apply, later)).isFalse();

        podPool.replace(PoolKey.MANAGER, List.of(
                busyPod(PoolKey.MANAGER, "mgr-1", PodState.RUNNING, "task-1", "b1", 100L)));
        assertThat(dispatcher.managerStillOwns(apply, later)).isTrue();
    }

    @Test
    void dispatchOnceBreaksToNextPoolWhenNoIdlePodInCurrentPool() {
        SchedulerProperties props = SchedulerTestFixtures.defaultProps();
        ExecutorDispatcher dispatcher = newDispatcher(props);

        // ALGO_A has NO idle pods, ALGO_B has 1 idle pod
        podPool.replace(ALGO_A, List.of(busyPod(ALGO_A, "exec-a-1", PodState.RUNNING, "t0", "b0", 100L)));
        podPool.replace(ALGO_B, List.of(idlePod(ALGO_B, "exec-b-1", 100L)));

        applyQueue.offer(ALGO_A, "task-a1", 1, "mgr-1", "http://10.0.0.1:8080");
        applyQueue.offer(ALGO_A, "task-a2", 1, "mgr-2", "http://10.0.0.2:8080");
        applyQueue.offer(ALGO_B, "task-b1", 2, "mgr-3", "http://10.0.0.3:8080");
        when(managerClient.executorAssigned(any(), any())).thenReturn(ApiResult.ok());

        dispatcher.dispatchOnce();

        // ALGO_A applies remain waiting; ALGO_B apply was dispatched
        assertThat(applyQueue.size(ALGO_A)).isEqualTo(2);
        assertThat(applyQueue.size(ALGO_B)).isZero();
        verify(managerClient).executorAssigned(eq(URI.create("http://10.0.0.3:8080")), any());
        verify(managerClient, never()).executorAssigned(eq(URI.create("http://10.0.0.1:8080")), any());
        verify(managerClient, never()).executorAssigned(eq(URI.create("http://10.0.0.2:8080")), any());
    }

    private static ExecutorService directExecutor() {
        return new AbstractExecutorService() {
            private volatile boolean shutdown;

            @Override
            public void shutdown() {
                shutdown = true;
            }

            @Override
            public List<Runnable> shutdownNow() {
                shutdown = true;
                return List.of();
            }

            @Override
            public boolean isShutdown() {
                return shutdown;
            }

            @Override
            public boolean isTerminated() {
                return shutdown;
            }

            @Override
            public boolean awaitTermination(long timeout, TimeUnit unit) {
                return true;
            }

            @Override
            public void execute(Runnable command) {
                command.run();
            }
        };
    }
}
