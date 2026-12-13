package com.xxx.agent.manager;

import com.xxx.agent.api.dto.AssignResult;
import com.xxx.agent.api.dto.AssignTaskRequest;
import com.xxx.agent.api.dto.ExecutorAssignment;
import com.xxx.agent.api.dto.JobReport;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.agent.task.TaskRepository;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ManagerController {
    private static final Logger log = LoggerFactory.getLogger(ManagerController.class);

    private final PodStateHolder stateHolder;
    private final TaskRepository taskRepository;
    private final TaskFlowRunner flowRunner;
    private final ExecutorWaiter executorWaiter;
    private final AgentPodProperties pod;

    public ManagerController(PodStateHolder stateHolder, TaskRepository taskRepository, TaskFlowRunner flowRunner,
                             ExecutorWaiter executorWaiter, AgentPodProperties pod) {
        this.stateHolder = stateHolder;
        this.taskRepository = taskRepository;
        this.flowRunner = flowRunner;
        this.executorWaiter = executorWaiter;
        this.pod = pod;
    }

    /** 在本地锁内依次执行：非 IDLE 抛 409 -> 数据库 CAS WAITING->RUNNING -> 发布 Nacos busy=true */
    @PostMapping("/agent/manager/v1/tasks")
    public ResponseEntity<ApiResult<AssignResult>> assign(@RequestBody AssignTaskRequest req) {
        if (!pod.isManager()) {
            return ResponseEntity.badRequest().body(ApiResult.error(ErrorCodes.BAD_REQUEST, "not a manager pod"));
        }
        AssignResult result = stateHolder.tryAssign(req.taskId(),
                () -> taskRepository.claim(req.taskId(), pod.name(), pod.ip()),
                () -> taskRepository.rollbackClaim(req.taskId(), pod.name()));
        log.info("assign task {}: {}", req.taskId(), result);
        if (result == AssignResult.ACCEPTED) {
            flowRunner.runAsync(req.taskId());
        }
        return ResponseEntity.ok(ApiResult.ok(result));
    }

    @PostMapping("/agent/manager/v1/executor-assignments")
    public ApiResult<Void> executorAssigned(@RequestBody ExecutorAssignment assignment) {
        if (executorWaiter.onAssigned(assignment)) {
            return ApiResult.ok();
        }
        return ApiResult.error(ErrorCodes.REJECTED, "manager is not waiting for " + assignment.taskId() + ":" + assignment.stage());
    }

    @PostMapping("/agent/manager/v1/job-reports")
    public ApiResult<Void> reportJob(@RequestBody JobReport report) {
        log.info("job report received: {}", report);
        executorWaiter.onReport(report);
        return ApiResult.ok();
    }
}
