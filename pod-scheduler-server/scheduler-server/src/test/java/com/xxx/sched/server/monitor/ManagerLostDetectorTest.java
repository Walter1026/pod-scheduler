package com.xxx.sched.server.monitor;

import com.xxx.agent.api.model.PodState;
import com.xxx.sched.server.SchedulerTestFixtures;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.task.Task;
import com.xxx.sched.server.task.TaskRepository;
import com.xxx.sched.server.task.TaskStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static com.xxx.sched.server.SchedulerTestFixtures.ALGO_A;
import static com.xxx.sched.server.SchedulerTestFixtures.busyPod;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ManagerLostDetectorTest {

    private PodPool podPool;
    private TaskRepository taskRepository;
    private ManagerLostDetector detector;

    @BeforeEach
    void setUp() {
        SchedulerProperties props = SchedulerTestFixtures.props(
                Duration.ofSeconds(60),
                Duration.ofSeconds(90),
                Duration.ofMillis(35),
                Duration.ofSeconds(10)
        );
        podPool = new PodPool(props);
        taskRepository = mock(TaskRepository.class);
        detector = new ManagerLostDetector(podPool, taskRepository, props);
    }

    @Test
    void marksManagerLostAfterDisappearanceAndGracePeriod() throws InterruptedException {
        detector.start(() -> true);
        try {
            PodView running = busyPod(PoolKey.MANAGER, "mgr-1", PodState.RUNNING, "task-1", "boot-1", 100L);
            podPool.replace(PoolKey.MANAGER, List.of(running));
            detector.onSnapshot(PoolKey.MANAGER, List.of(running));
            assertThat(detector.pendingCount()).isZero();

            // Manager disappears
            podPool.replace(PoolKey.MANAGER, List.of());
            detector.onSnapshot(PoolKey.MANAGER, List.of());
            assertThat(detector.pendingCount()).isEqualTo(1);

            // Before grace expires: not marked lost yet
            detector.checkPending();
            verify(taskRepository, never()).failManagerLost(anyString(), anyString(), anyString());

            Thread.sleep(50);
            detector.checkPending();

            assertThat(detector.pendingCount()).isZero();
            verify(taskRepository).failManagerLost(eq("task-1"), eq("mgr-1"), anyString());
        } finally {
            detector.stop();
        }
    }

    @Test
    void marksManagerLostWhenBootIdChanges() throws InterruptedException {
        detector.start(() -> true);
        try {
            PodView before = busyPod(PoolKey.MANAGER, "mgr-1", PodState.RUNNING, "task-1", "boot-1", 100L);
            PodView restarted = busyPod(PoolKey.MANAGER, "mgr-1", PodState.IDLE, null, "boot-2", 200L);

            podPool.replace(PoolKey.MANAGER, List.of(before));
            detector.onSnapshot(PoolKey.MANAGER, List.of(before));

            podPool.replace(PoolKey.MANAGER, List.of(restarted));
            detector.onSnapshot(PoolKey.MANAGER, List.of(restarted));
            assertThat(detector.pendingCount()).isEqualTo(1);

            Thread.sleep(50);
            detector.checkPending();

            verify(taskRepository).failManagerLost(eq("task-1"), eq("mgr-1"), anyString());
        } finally {
            detector.stop();
        }
    }

    @Test
    void doesNotMarkLostIfManagerRecoversWithinGrace() throws InterruptedException {
        detector.start(() -> true);
        try {
            PodView mgr = busyPod(PoolKey.MANAGER, "mgr-1", PodState.RUNNING, "task-1", "boot-1", 100L);
            podPool.replace(PoolKey.MANAGER, List.of(mgr));
            detector.onSnapshot(PoolKey.MANAGER, List.of(mgr));

            // Brief network glitch: disappears from Nacos
            podPool.replace(PoolKey.MANAGER, List.of());
            detector.onSnapshot(PoolKey.MANAGER, List.of());
            assertThat(detector.pendingCount()).isEqualTo(1);

            // Reappears with same taskId and bootId before checkPending runs after grace
            podPool.replace(PoolKey.MANAGER, List.of(mgr));
            detector.onSnapshot(PoolKey.MANAGER, List.of(mgr));

            Thread.sleep(50);
            detector.checkPending();

            assertThat(detector.pendingCount()).isZero();
            verify(taskRepository, never()).failManagerLost(anyString(), anyString(), anyString());
        } finally {
            detector.stop();
        }
    }

    @Test
    void ignoresNonManagerPoolSnapshotsAndSkipsWhenInactive() throws InterruptedException {
        PodView exec = busyPod(ALGO_A, "exec-1", PodState.RUNNING, "task-1", "boot-1", 100L);
        detector.onSnapshot(ALGO_A, List.of(exec));
        detector.onSnapshot(ALGO_A, List.of());
        assertThat(detector.pendingCount()).isZero();

        // Inactive by default: checkPending and sweep do nothing
        PodView mgr = busyPod(PoolKey.MANAGER, "mgr-1", PodState.RUNNING, "task-2", "boot-1", 100L);
        detector.onSnapshot(PoolKey.MANAGER, List.of(mgr));
        detector.onSnapshot(PoolKey.MANAGER, List.of());
        Thread.sleep(50);
        detector.checkPending();
        detector.sweep();

        assertThat(detector.pendingCount()).isEqualTo(1);
        verify(taskRepository, never()).failManagerLost(anyString(), anyString(), anyString());
        verify(taskRepository, never()).findRunningNotUpdatedSince(any());
    }

    @Test
    void sweepSkipsWhenPoolViewIsStaleAndMarksLostWhenFresh() {
        detector.start(() -> true);
        try {
            // Pool never refreshed -> stale -> sweep skips
            detector.sweep();
            verify(taskRepository, never()).findRunningNotUpdatedSince(any());

            // Refresh manager pool with mgr-ok holding task-ok
            podPool.replace(PoolKey.MANAGER, List.of(
                    busyPod(PoolKey.MANAGER, "mgr-ok", PodState.RUNNING, "task-ok", "b1", 100L),
                    busyPod(PoolKey.MANAGER, "mgr-other", PodState.RUNNING, "task-different", "b2", 100L)
            ));
            Task ok = runningTask("task-ok", "mgr-ok");
            Task gone = runningTask("task-gone", "mgr-missing");
            Task reassigned = runningTask("task-old", "mgr-other");
            when(taskRepository.findRunningNotUpdatedSince(any())).thenReturn(List.of(ok, gone, reassigned));

            detector.sweep();

            verify(taskRepository, never()).failManagerLost(eq("task-ok"), anyString(), anyString());
            verify(taskRepository).failManagerLost(eq("task-gone"), eq("mgr-missing"), anyString());
            verify(taskRepository).failManagerLost(eq("task-old"), eq("mgr-other"), anyString());
        } finally {
            detector.stop();
        }
    }

    private static Task runningTask(String taskId, String managerPod) {
        return new Task(taskId, "s3://b/p", 100L, 1, TaskStatus.RUNNING, managerPod, "10.0.0.1",
                null, null, null, null, null, null, null, 0, null, null, null, null);
    }
}
