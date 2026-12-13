package com.xxx.agent.config;

import com.xxx.agent.api.model.PodRole;
import com.xxx.agent.api.model.ResourceType;
import org.junit.jupiter.api.Test;
import org.springframework.util.unit.DataSize;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class AgentPropertiesTest {

    @Test
    void algoTimeoutComputesBasePlusSizeGbTimesPerGbTimesFactorCappedAtMax() {
        AgentProperties.AlgoTimeout cfg = new AgentProperties.AlgoTimeout(
                Duration.ofMinutes(10),
                Duration.ofMinutes(4),
                3.0,
                Duration.ofHours(12),
                Duration.ofMinutes(30)
        );
        long oneGb = 1024L * 1024L * 1024L;

        // 0 and negative bytes -> base
        assertThat(cfg.timeoutFor(0)).isEqualTo(Duration.ofMinutes(10));
        assertThat(cfg.timeoutFor(-100)).isEqualTo(Duration.ofMinutes(10));

        // 2 GB -> 10m + 2 * 4m * 3.0 = 34m
        assertThat(cfg.timeoutFor(2 * oneGb)).isEqualTo(Duration.ofMinutes(34));

        // 0.5 GB -> 10m + 0.5 * 4m * 3.0 = 16m
        assertThat(cfg.timeoutFor(oneGb / 2)).isEqualTo(Duration.ofMinutes(16));

        // 100 GB -> 10m + 1200m = 1210m -> capped at 12h (720m)
        assertThat(cfg.timeoutFor(100 * oneGb)).isEqualTo(Duration.ofHours(12));
    }

    @Test
    void ossDownloadTimeoutComputesBasePlusSizeDividedByMinBandwidth() {
        AgentProperties.Oss oss = new AgentProperties.Oss(
                "http://oss", "us-east-1", "ak", "sk", true,
                Duration.ofMinutes(5), DataSize.ofMegabytes(20));

        assertThat(oss.downloadTimeout(0)).isEqualTo(Duration.ofMinutes(5));
        assertThat(oss.downloadTimeout(-1)).isEqualTo(Duration.ofMinutes(5));

        // 200 MB / (20 MB/s) = 10s -> 5m10s
        long twoHundredMb = DataSize.ofMegabytes(200).toBytes();
        assertThat(oss.downloadTimeout(twoHundredMb)).isEqualTo(Duration.ofSeconds(310));
    }

    @Test
    void agentPodPropertiesValidationAndDerivedNames() {
        AgentPodProperties mgr = new AgentPodProperties("mgr-1", "10.0.0.1", "n1", 8080, PodRole.MANAGER, null, null, "1");
        assertThat(mgr.isExecutorTypeComplete()).isTrue();
        assertThat(mgr.nacosService()).isEqualTo("task-manager-agent");
        assertThat(mgr.baseAddr()).isEqualTo("http://10.0.0.1:8080");

        AgentPodProperties execOk = new AgentPodProperties("exec-1", "10.0.0.2", "n2", 8081, PodRole.EXECUTOR, ResourceType.CPU_GPU, "algo-b", "1");
        assertThat(execOk.isExecutorTypeComplete()).isTrue();
        assertThat(execOk.nacosService()).isEqualTo("task-executor-algo-b");

        AgentPodProperties execNoResource = new AgentPodProperties("exec-2", "10.0.0.3", "n2", 8081, PodRole.EXECUTOR, null, "algo-b", "1");
        assertThat(execNoResource.isExecutorTypeComplete()).isFalse();

        AgentPodProperties execNoAlgo = new AgentPodProperties("exec-3", "10.0.0.4", "n2", 8081, PodRole.EXECUTOR, ResourceType.CPU, " ", "1");
        assertThat(execNoAlgo.isExecutorTypeComplete()).isFalse();
    }
}
