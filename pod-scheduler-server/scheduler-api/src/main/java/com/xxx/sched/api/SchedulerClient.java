package com.xxx.sched.api;

import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ExecutorApplyRequest;
import com.xxx.sched.api.dto.TaskReport;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;

/**
 * manager -> scheduler。按服务名调用，Nacos 中只有主节点注册了 {@code scheduler-server}。
 */
@FeignClient(name = "scheduler-server", contextId = "schedulerClient")
public interface SchedulerClient {

    /** 申请执行 Pod（幂等：taskId + stage），分配结果通过 ManagerAgentClient#executorAssigned 回调 */
    @PostMapping("/scheduler/v1/executor-applies")
    ApiResult<Void> applyExecutor(@RequestBody ExecutorApplyRequest request);

    @DeleteMapping("/scheduler/v1/executor-applies")
    ApiResult<Void> cancelApply(@RequestParam("taskId") String taskId, @RequestParam("stage") int stage);

    /** 任务最终结果，用于统计和告警 */
    @PostMapping("/scheduler/v1/task-reports")
    ApiResult<Void> reportTask(@RequestBody TaskReport report);
}
