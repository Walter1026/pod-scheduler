package com.xxx.agent.api;

import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.api.dto.JobStatusView;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.sched.api.dto.ApiResult;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

import java.net.URI;

@FeignClient(name = "executor-agent", contextId = "executorAgentClient", url = "http://pod-direct")
public interface ExecutorAgentClient {

    /** IDLE -> RESERVED；已被占用返回 409；同一 taskId 重复调用幂等 */
    @PostMapping("/agent/executor/v1/reservations")
    ApiResult<Void> reserve(URI target, @RequestBody ReserveRequest request);

    /** RESERVED -> IDLE（如 OSS 加载失败时） */
    @DeleteMapping("/agent/executor/v1/reservations/{taskId}")
    ApiResult<Void> unreserve(URI target, @PathVariable("taskId") String taskId);

    /** RESERVED -> RUNNING */
    @PostMapping("/agent/executor/v1/jobs")
    ApiResult<Void> dispatch(URI target, @RequestBody JobRequest request);

    @GetMapping("/agent/executor/v1/jobs/{taskId}")
    ApiResult<JobStatusView> getJob(URI target, @PathVariable("taskId") String taskId);
}
