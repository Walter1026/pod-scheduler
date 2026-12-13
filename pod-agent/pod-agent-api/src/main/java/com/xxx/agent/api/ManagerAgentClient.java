package com.xxx.agent.api;

import com.xxx.agent.api.dto.AssignResult;
import com.xxx.agent.api.dto.AssignTaskRequest;
import com.xxx.agent.api.dto.ExecutorAssignment;
import com.xxx.agent.api.dto.JobReport;
import com.xxx.sched.api.dto.ApiResult;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

import java.net.URI;

/** 指定 Pod 调用：第一个参数传目标 Pod 的基础地址 */
@FeignClient(name = "manager-agent", contextId = "managerAgentClient", url = "http://pod-direct")
public interface ManagerAgentClient {

    /** 返回 ACCEPTED，或 TASK_NOT_WAITING（任务已被处理）；manager 忙时返回 409 */
    @PostMapping("/agent/manager/v1/tasks")
    ApiResult<AssignResult> assignTask(URI target, @RequestBody AssignTaskRequest request);

    @PostMapping("/agent/manager/v1/executor-assignments")
    ApiResult<Void> executorAssigned(URI target, @RequestBody ExecutorAssignment assignment);

    @PostMapping("/agent/manager/v1/job-reports")
    ApiResult<Void> reportJob(URI target, @RequestBody JobReport report);
}
