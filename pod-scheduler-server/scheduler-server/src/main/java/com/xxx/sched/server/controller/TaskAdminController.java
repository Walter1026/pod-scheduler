package com.xxx.sched.server.controller;

import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import com.xxx.sched.server.config.MqClients;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.task.ExecRecord;
import com.xxx.sched.server.task.ExecRecordRepository;
import com.xxx.sched.server.task.Task;
import com.xxx.sched.server.task.TaskRepository;
import com.xxx.sched.server.task.TaskStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** 管理接口（方案 8.6）：主备节点都可调用，只读写数据库和 MQ */
@RestController
public class TaskAdminController {
    private static final Logger log = LoggerFactory.getLogger(TaskAdminController.class);

    private final TaskRepository taskRepository;
    private final ExecRecordRepository execRecordRepository;
    private final MqClients mq;
    private final SchedulerProperties props;

    public TaskAdminController(TaskRepository taskRepository, ExecRecordRepository execRecordRepository, MqClients mq,
                               SchedulerProperties props) {
        this.taskRepository = taskRepository;
        this.execRecordRepository = execRecordRepository;
        this.mq = mq;
        this.props = props;
    }

    @GetMapping("/scheduler/v1/tasks")
    public ApiResult<List<Task>> list(@RequestParam(value = "status", required = false) TaskStatus status,
                                      @RequestParam(value = "failType", required = false) String failType,
                                      @RequestParam(value = "limit", defaultValue = "100") int limit) {
        return ApiResult.ok(taskRepository.list(status, failType, Math.max(1, Math.min(limit, 1000))));
    }

    @GetMapping("/scheduler/v1/tasks/{taskId}")
    public ResponseEntity<ApiResult<TaskDetail>> detail(@PathVariable("taskId") String taskId) {
        return taskRepository.find(taskId)
                .map(t -> ResponseEntity.ok(ApiResult.ok(new TaskDetail(t, execRecordRepository.findByTaskId(taskId)))))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.NOT_FOUND).body(ApiResult.error(ErrorCodes.NOT_FOUND, "task not found")));
    }

    /** 人工重提：CAS FAILED -> WAITING，然后发送 MQ，从当前 stage 继续 */
    @PostMapping("/scheduler/v1/tasks/{taskId}/resubmit")
    public ResponseEntity<ApiResult<Map<String, Object>>> resubmit(@PathVariable("taskId") String taskId) throws Exception {
        int n = taskRepository.resubmit(taskId);
        if (n == 0) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(ApiResult.error(ErrorCodes.INVALID_STATE, "task is not FAILED, or failType is TASK_NOT_FOUND"));
        }
        String messageId = mq.sendTask(taskId);
        log.info("task resubmitted: taskId={}, messageId={}", taskId, messageId);
        return ResponseEntity.ok(ApiResult.ok(Map.of("taskId", taskId, "messageId", messageId)));
    }

    /**
     * 开发/演示用：模拟上游系统向 TASK_SCHEDULE 投递 {"taskId": ...}。需要 scheduler.dev-endpoints=true。
     */
    @PostMapping("/scheduler/v1/dev/tasks/{taskId}/publish")
    public ResponseEntity<ApiResult<Map<String, Object>>> publish(@PathVariable("taskId") String taskId) throws Exception {
        if (!props.devEndpoints()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(ApiResult.error(ErrorCodes.NOT_FOUND, "dev endpoints disabled"));
        }
        String messageId = mq.sendTask(taskId);
        return ResponseEntity.ok(ApiResult.ok(Map.of("taskId", taskId, "messageId", messageId)));
    }

    public record TaskDetail(Task task, List<ExecRecord> execRecords) {
    }
}
