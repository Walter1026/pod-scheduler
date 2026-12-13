package com.xxx.agent.api.dto;

/**
 * scheduler -> manager：分配到的执行 Pod。
 *
 * @param service 该执行 Pod 所在的 Nacos 服务名（manager 用它判断执行 Pod 是否消失）
 */
public record ExecutorAssignment(String taskId,
                                 int stage,
                                 String pool,
                                 String service,
                                 String podName,
                                 String podIp,
                                 int port,
                                 String nodeName,
                                 String bootId) {
}
