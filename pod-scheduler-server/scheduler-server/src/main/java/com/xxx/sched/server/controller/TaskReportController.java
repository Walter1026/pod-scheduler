package com.xxx.sched.server.controller;

import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.TaskReport;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** 任务最终结果，用于统计和告警 */
@RestController
public class TaskReportController {
    private static final Logger log = LoggerFactory.getLogger(TaskReportController.class);

    private final MeterRegistry meterRegistry;

    public TaskReportController(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    @PostMapping("/scheduler/v1/task-reports")
    public ApiResult<Void> report(@RequestBody TaskReport report) {
        String failType = report.failType() == null ? "NONE" : report.failType().name();
        meterRegistry.counter("sched_task_total", "result", report.success() ? "COMPLETED" : "FAILED", "fail_type", failType)
                .increment();
        if (report.success()) {
            log.info("task completed: taskId={}, manager={}", report.taskId(), report.managerPod());
        } else {
            log.error("[ALERT] task failed: taskId={}, stage={}, failType={}, executor={}({}, node {}), manager={}, message={}",
                    report.taskId(), report.stage(), failType, report.executorPod(), report.executorIp(),
                    report.executorNode(), report.managerPod(), report.message());
        }
        return ApiResult.ok();
    }
}
