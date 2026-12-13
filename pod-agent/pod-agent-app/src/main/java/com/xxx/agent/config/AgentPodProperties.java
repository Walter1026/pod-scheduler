package com.xxx.agent.config;

import com.xxx.agent.api.model.PodRole;
import com.xxx.agent.api.model.ResourceType;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Pod 类型配置（方案 4.2）：K8s 标签 -> Downward API 环境变量 -> 这里。
 * Spring Boot 的宽松枚举转换会把 {@code cpu-gpu} 转为 {@code CPU_GPU}，空字符串转为 null。
 * 标签漏配或拼写错误时启动校验直接失败。
 */
@Validated
@ConfigurationProperties(prefix = "agent.pod")
public record AgentPodProperties(@NotBlank String name,
                                 @NotBlank String ip,
                                 String node,
                                 int port,
                                 @NotNull PodRole role,
                                 ResourceType resource,
                                 String algorithm,
                                 String version) {

    @AssertTrue(message = "executor 必须配置 sched.io/resource 和 sched.io/algorithm 标签")
    public boolean isExecutorTypeComplete() {
        return role != PodRole.EXECUTOR || (resource != null && algorithm != null && !algorithm.isBlank());
    }

    /** 按资源池拆分服务名（方案 2.5） */
    public String nacosService() {
        return role == PodRole.MANAGER ? "task-manager-agent" : "task-executor-" + algorithm;
    }

    public boolean isManager() {
        return role == PodRole.MANAGER;
    }

    public boolean isExecutor() {
        return role == PodRole.EXECUTOR;
    }

    /** 本 Pod 的基础地址（供 scheduler / executor 回调） */
    public String baseAddr() {
        return "http://" + ip + ":" + port;
    }
}
