package com.xxx.agent.executor;

import com.xxx.agent.AgentTestFixtures;
import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.api.dto.JobStatusView;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.agent.api.model.PodState;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExecutorControllerTest {

    @Test
    void rejectsRequestsOnManagerPod() {
        PodStateHolder stateHolder = mock(PodStateHolder.class);
        JobRunner jobRunner = mock(JobRunner.class);
        ExecutorController controller = new ExecutorController(stateHolder, jobRunner, AgentTestFixtures.managerPod());

        ResponseEntity<ApiResult<Void>> r1 = controller.reserve(new ReserveRequest("t1", 1, "m", "http://m", 0));
        ResponseEntity<ApiResult<Void>> r2 = controller.dispatch(new JobRequest("t1", 1, "m", "http://m", "/i", "/o", 1));

        assertThat(r1.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(r2.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void dispatchTriggersExecuteAsyncOnlyOnFirstTransitionAndGetJobReturns404WhenMissing() {
        PodStateHolder stateHolder = mock(PodStateHolder.class);
        JobRunner jobRunner = mock(JobRunner.class);
        ExecutorController controller = new ExecutorController(stateHolder, jobRunner, AgentTestFixtures.executorPod());

        JobRequest req = new JobRequest("t1", 1, "mgr-1", "http://mgr", "/in", "/out", 10L);
        when(stateHolder.toRunning(req)).thenReturn(true).thenReturn(false);

        assertThat(controller.dispatch(req).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(controller.dispatch(req).getStatusCode()).isEqualTo(HttpStatus.OK);
        verify(jobRunner).executeAsync(req);

        when(jobRunner.view("missing")).thenReturn(null);
        ResponseEntity<ApiResult<JobStatusView>> missing = controller.getJob("missing");
        assertThat(missing.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(missing.getBody().code()).isEqualTo(ErrorCodes.NOT_FOUND);

        JobStatusView view = new JobStatusView("t1", 1, JobStatusView.RUNNING, PodState.RUNNING, "b1", null, null, 0.5);
        when(jobRunner.view("t1")).thenReturn(view);
        ResponseEntity<ApiResult<JobStatusView>> found = controller.getJob("t1");
        assertThat(found.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(found.getBody().data()).isEqualTo(view);

        verify(stateHolder, never()).reserve(org.mockito.ArgumentMatchers.any());
    }
}
