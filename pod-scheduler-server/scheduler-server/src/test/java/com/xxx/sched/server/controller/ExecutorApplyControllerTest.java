package com.xxx.sched.server.controller;

import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import com.xxx.sched.api.dto.ExecutorApplyRequest;
import com.xxx.sched.server.SchedulerTestFixtures;
import com.xxx.sched.server.dispatch.DispatchSignal;
import com.xxx.sched.server.dispatch.ExecutorApplyQueue;
import com.xxx.sched.server.leader.LeadershipListener;
import com.xxx.sched.server.pool.PoolResolver;
import com.xxx.sched.server.task.Task;
import com.xxx.sched.server.task.TaskRepository;
import com.xxx.sched.server.task.TaskStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.Optional;

import static com.xxx.sched.server.SchedulerTestFixtures.ALGO_A;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExecutorApplyControllerTest {

    private LeadershipListener leadership;
    private TaskRepository taskRepository;
    private ExecutorApplyQueue applyQueue;
    private DispatchSignal signal;
    private ExecutorApplyController controller;

    @BeforeEach
    void setUp() {
        leadership = mock(LeadershipListener.class);
        when(leadership.isActive()).thenReturn(true);
        taskRepository = mock(TaskRepository.class);
        applyQueue = new ExecutorApplyQueue();
        signal = spy(new DispatchSignal());
        controller = new ExecutorApplyController(leadership, taskRepository,
                new PoolResolver(SchedulerTestFixtures.defaultProps()), applyQueue, signal);
    }

    private static Task task(String taskId, int stage, TaskStatus status, String managerPod) {
        return new Task(taskId, "s3://b/p", 10L, stage, status, managerPod, "10.0.0.1",
                null, null, null, null, null, null, null, 0, null, null, null, null);
    }

    @Test
    void standbyReturns503NotLeader() {
        when(leadership.isActive()).thenReturn(false);

        ResponseEntity<ApiResult<Void>> applyResp = controller.apply(
                new ExecutorApplyRequest("t1", 1, "mgr-1", "http://10.0.0.1:8080"));
        ResponseEntity<ApiResult<Void>> cancelResp = controller.cancel("t1", 1);

        assertThat(applyResp.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(applyResp.getBody().code()).isEqualTo(ErrorCodes.NOT_LEADER);
        assertThat(cancelResp.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(cancelResp.getBody().code()).isEqualTo(ErrorCodes.NOT_LEADER);
    }

    @Test
    void validatesTaskOwnershipStageAndEnqueuesValidApply() {
        // Missing fields -> 400
        ResponseEntity<ApiResult<Void>> bad = controller.apply(new ExecutorApplyRequest(null, 1, "mgr-1", "http://x"));
        assertThat(bad.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        // Wrong manager -> REJECTED
        when(taskRepository.find("t1")).thenReturn(Optional.of(task("t1", 1, TaskStatus.RUNNING, "mgr-other")));
        ResponseEntity<ApiResult<Void>> rejected = controller.apply(
                new ExecutorApplyRequest("t1", 1, "mgr-1", "http://10.0.0.1:8080"));
        assertThat(rejected.getBody().code()).isEqualTo(ErrorCodes.REJECTED);

        // Stage mismatch -> STALE
        when(taskRepository.find("t1")).thenReturn(Optional.of(task("t1", 2, TaskStatus.RUNNING, "mgr-1")));
        ResponseEntity<ApiResult<Void>> stale = controller.apply(
                new ExecutorApplyRequest("t1", 1, "mgr-1", "http://10.0.0.1:8080"));
        assertThat(stale.getBody().code()).isEqualTo(ErrorCodes.STALE);

        // Valid -> enqueued + signal woken
        when(taskRepository.find("t1")).thenReturn(Optional.of(task("t1", 1, TaskStatus.RUNNING, "mgr-1")));
        ResponseEntity<ApiResult<Void>> ok = controller.apply(
                new ExecutorApplyRequest("t1", 1, "mgr-1", "http://10.0.0.1:8080"));
        assertThat(ok.getBody().isOk()).isTrue();
        assertThat(applyQueue.size(ALGO_A)).isEqualTo(1);
        verify(signal).wake();

        // Cancel removes from queue
        ResponseEntity<ApiResult<Void>> cancelled = controller.cancel("t1", 1);
        assertThat(cancelled.getBody().isOk()).isTrue();
        assertThat(applyQueue.size(ALGO_A)).isZero();
    }
}
