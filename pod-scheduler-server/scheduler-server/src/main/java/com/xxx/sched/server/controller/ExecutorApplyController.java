package com.xxx.sched.server.controller;

import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import com.xxx.sched.api.dto.ExecutorApplyRequest;
import com.xxx.sched.server.dispatch.DispatchSignal;
import com.xxx.sched.server.dispatch.ExecutorApplyQueue;
import com.xxx.sched.server.leader.LeadershipListener;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.pool.PoolResolver;
import com.xxx.sched.server.task.Task;
import com.xxx.sched.server.task.TaskRepository;
import com.xxx.sched.server.task.TaskStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Objects;
import java.util.Optional;

/** 方案 8.4：只在主节点处理，否则返回 503 NOT_LEADER */
@RestController
public class ExecutorApplyController {
    private static final Logger log = LoggerFactory.getLogger(ExecutorApplyController.class);

    private final LeadershipListener leadership;
    private final TaskRepository taskRepository;
    private final PoolResolver poolResolver;
    private final ExecutorApplyQueue applyQueue;
    private final DispatchSignal signal;

    public ExecutorApplyController(LeadershipListener leadership, TaskRepository taskRepository, PoolResolver poolResolver,
                                   ExecutorApplyQueue applyQueue, DispatchSignal signal) {
        this.leadership = leadership;
        this.taskRepository = taskRepository;
        this.poolResolver = poolResolver;
        this.applyQueue = applyQueue;
        this.signal = signal;
    }

    @PostMapping("/scheduler/v1/executor-applies")
    public ResponseEntity<ApiResult<Void>> apply(@RequestBody ExecutorApplyRequest req) {
        if (!leadership.isActive()) {
            return notLeader();
        }
        if (req.taskId() == null || req.managerPod() == null || req.managerAddr() == null) {
            return ResponseEntity.badRequest().body(ApiResult.error(ErrorCodes.BAD_REQUEST, "taskId/managerPod/managerAddr required"));
        }
        Optional<Task> task = taskRepository.find(req.taskId());
        if (task.isEmpty() || task.get().status() != TaskStatus.RUNNING
                || !Objects.equals(task.get().managerPod(), req.managerPod())) {
            log.info("reject apply {}:{} from {}: task not running or owned by another manager", req.taskId(), req.stage(), req.managerPod());
            return ResponseEntity.ok(ApiResult.error(ErrorCodes.REJECTED, "task is not RUNNING or manager mismatch"));
        }
        if (task.get().stage() != req.stage()) {
            return ResponseEntity.ok(ApiResult.error(ErrorCodes.STALE, "stage in db is " + task.get().stage()));
        }
        Optional<PoolKey> pool = poolResolver.poolForStage(req.stage());
        if (pool.isEmpty()) {
            return ResponseEntity.ok(ApiResult.error(ErrorCodes.BAD_REQUEST, "no pool routed for stage " + req.stage()));
        }
        applyQueue.offer(pool.get(), req.taskId(), req.stage(), req.managerPod(), req.managerAddr());
        signal.wake();
        return ResponseEntity.ok(ApiResult.ok());
    }

    @DeleteMapping("/scheduler/v1/executor-applies")
    public ResponseEntity<ApiResult<Void>> cancel(@RequestParam("taskId") String taskId, @RequestParam("stage") int stage) {
        if (!leadership.isActive()) {
            return notLeader();
        }
        applyQueue.cancel(taskId, stage);
        return ResponseEntity.ok(ApiResult.ok());
    }

    static ResponseEntity<ApiResult<Void>> notLeader() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(ApiResult.error(ErrorCodes.NOT_LEADER, "not leader"));
    }
}
