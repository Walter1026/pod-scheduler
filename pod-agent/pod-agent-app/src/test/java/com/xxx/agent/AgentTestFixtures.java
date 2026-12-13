package com.xxx.agent;

import com.xxx.agent.api.model.PodRole;
import com.xxx.agent.api.model.ResourceType;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.Map;

public final class AgentTestFixtures {

    private AgentTestFixtures() {
    }

    public static AgentPodProperties managerPod() {
        return new AgentPodProperties("mgr-1", "10.0.0.10", "node-m", 8080, PodRole.MANAGER, null, null, "1.0");
    }

    public static AgentPodProperties executorPod() {
        return new AgentPodProperties("exec-a-1", "10.0.0.20", "node-e", 8080, PodRole.EXECUTOR, ResourceType.CPU, "algo-a", "1.0");
    }

    public static AgentProperties fastProps(String stateFile, String dataRoot) {
        return new AgentProperties(
                stateFile,
                dataRoot,
                3,
                Map.of(1, "algo-a", 2, "algo-b"),
                "task-manager-agent",
                "POD_POOL",
                Duration.ofSeconds(10),
                new AgentProperties.Manager(
                        Duration.ofMillis(120),  // applyResendInterval
                        Duration.ofMillis(30),   // retryDelay
                        Duration.ofMillis(50),   // executorLostGrace
                        Duration.ofMillis(80),   // jobPollInterval
                        Duration.ofMillis(15),   // lostCheckInterval
                        Duration.ofMinutes(10)   // defaultPrepareTimeout
                ),
                new AgentProperties.Executor(
                        Duration.ofMillis(10),   // statusPollInterval
                        3,                       // crashThreshold
                        Duration.ofSeconds(30),  // reservedCheckInterval
                        Duration.ofMillis(50),   // reservedGraceAfterDeadline
                        3,                       // stageUpdateRetries
                        Duration.ofMillis(5)     // stageUpdateBackoff
                ),
                new AgentProperties.Algorithm(
                        "http://localhost:9000",
                        Duration.ofMillis(10),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(2)
                ),
                new AgentProperties.Oss(
                        "http://localhost:9001",
                        "us-east-1",
                        "ak",
                        "sk",
                        true,
                        Duration.ofMinutes(5),
                        DataSize.ofMegabytes(20)
                ),
                Map.of(
                        "algo-a", new AgentProperties.AlgoTimeout(
                                Duration.ofMillis(100), Duration.ofMillis(20), 2.0, Duration.ofSeconds(10), Duration.ofMillis(60))
                )
        );
    }
}
