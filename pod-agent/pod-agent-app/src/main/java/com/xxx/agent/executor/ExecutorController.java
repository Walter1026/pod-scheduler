package com.xxx.agent.executor;

import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.api.dto.JobStatusView;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ExecutorController {
    private static final Logger log = LoggerFactory.getLogger(ExecutorController.class);

    private final PodStateHolder stateHolder;
    private final JobRunner jobRunner;
    private final AgentPodProperties pod;

    public ExecutorController(PodStateHolder stateHolder, JobRunner jobRunner, AgentPodProperties pod) {
        this.stateHolder = stateHolder;
        this.jobRunner = jobRunner;
        this.pod = pod;
    }

    /** IDLE -> RESERVED；已被占用返回 409；同一 taskId 重复调用幂等 */
    @PostMapping("/agent/executor/v1/reservations")
    public ResponseEntity<ApiResult<Void>> reserve(@RequestBody ReserveRequest req) {
        if (!pod.isExecutor()) {
            return notExecutor();
        }
        stateHolder.reserve(req);
        log.info("reserved by manager {} for task {} stage {}", req.managerPod(), req.taskId(), req.stage());
        return ResponseEntity.ok(ApiResult.ok());
    }

    /** RESERVED -> IDLE */
    @DeleteMapping("/agent/executor/v1/reservations/{taskId}")
    public ApiResult<Void> unreserve(@PathVariable("taskId") String taskId) {
        if (stateHolder.unreserve(taskId)) {
            log.info("unreserved task {}", taskId);
        }
        return ApiResult.ok();
    }

    /** RESERVED -> RUNNING */
    @PostMapping("/agent/executor/v1/jobs")
    public ResponseEntity<ApiResult<Void>> dispatch(@RequestBody JobRequest job) {
        if (!pod.isExecutor()) {
            return notExecutor();
        }
        if (stateHolder.toRunning(job)) {
            jobRunner.executeAsync(job);
        }
        return ResponseEntity.ok(ApiResult.ok());
    }

    @GetMapping("/agent/executor/v1/jobs/{taskId}")
    public ResponseEntity<ApiResult<JobStatusView>> getJob(@PathVariable("taskId") String taskId) {
        JobStatusView view = jobRunner.view(taskId);
        if (view == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(ApiResult.error(ErrorCodes.NOT_FOUND, "job not found"));
        }
        return ResponseEntity.ok(ApiResult.ok(view));
    }

    private static <T> ResponseEntity<ApiResult<T>> notExecutor() {
        return ResponseEntity.badRequest().body(ApiResult.error(ErrorCodes.BAD_REQUEST, "not an executor pod"));
    }
}
